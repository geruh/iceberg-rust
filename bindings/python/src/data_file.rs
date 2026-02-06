// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use std::collections::HashMap;
use std::sync::Arc;

use iceberg::spec::{
    DataFile, DataFileFormat, PrimitiveLiteral, PrimitiveType, StructType, Type,
    decimal_from_i128_with_scale,
};
use pyo3::IntoPyObjectExt;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyBytes;

/// Convert a primitive literal to a native Python object using the field's type.
fn literal_to_python(
    py: Python<'_>,
    data_type: &PrimitiveType,
    literal: &PrimitiveLiteral,
) -> PyResult<Py<PyAny>> {
    match (data_type, literal) {
        (PrimitiveType::Boolean, PrimitiveLiteral::Boolean(v)) => v.into_py_any(py),
        (PrimitiveType::Int, PrimitiveLiteral::Int(v)) => v.into_py_any(py),
        (PrimitiveType::Long, PrimitiveLiteral::Long(v)) => v.into_py_any(py),
        (PrimitiveType::Float, PrimitiveLiteral::Float(v)) => v.0.into_py_any(py),
        (PrimitiveType::Double, PrimitiveLiteral::Double(v)) => v.0.into_py_any(py),
        (PrimitiveType::String, PrimitiveLiteral::String(v)) => v.into_py_any(py),
        (PrimitiveType::Binary, PrimitiveLiteral::Binary(v)) => {
            PyBytes::new(py, v).into_py_any(py)
        }
        (PrimitiveType::Fixed(_), PrimitiveLiteral::Binary(v)) => {
            PyBytes::new(py, v).into_py_any(py)
        }
        (PrimitiveType::Date, PrimitiveLiteral::Int(v)) => v.into_py_any(py),
        (PrimitiveType::Time, PrimitiveLiteral::Long(v)) => v.into_py_any(py),
        (PrimitiveType::Timestamp, PrimitiveLiteral::Long(v)) => v.into_py_any(py),
        (PrimitiveType::Timestamptz, PrimitiveLiteral::Long(v)) => v.into_py_any(py),
        (PrimitiveType::TimestampNs, PrimitiveLiteral::Long(v)) => v.into_py_any(py),
        (PrimitiveType::TimestamptzNs, PrimitiveLiteral::Long(v)) => v.into_py_any(py),
        (
            PrimitiveType::Decimal {
                precision: _,
                scale,
            },
            PrimitiveLiteral::Int128(v),
        ) => {
            let decimal = decimal_from_i128_with_scale(*v, *scale);
            let decimal_class = py.import("decimal")?.getattr("Decimal")?;
            decimal_class.call1((decimal.to_string(),))?.into_py_any(py)
        }
        (_, PrimitiveLiteral::AboveMax) => {
            Err(PyValueError::new_err("AboveMax is not supported"))
        }
        (_, PrimitiveLiteral::BelowMin) => {
            Err(PyValueError::new_err("BelowMin is not supported"))
        }
        (data_type, literal) => Err(PyValueError::new_err(format!(
            "Unsupported type/literal combination: {:?}/{:?}",
            data_type, literal
        ))),
    }
}

#[pyclass]
pub struct PyDataFile {
    inner: DataFile,
    /// The partition type is needed to resolve partition tuple.
    partition_type: Arc<StructType>,
}

#[pymethods]
impl PyDataFile {
    #[getter]
    fn content(&self) -> i32 {
        self.inner.content_type() as i32
    }

    #[getter]
    fn file_path(&self) -> &str {
        self.inner.file_path()
    }

    #[getter]
    fn file_format(&self) -> &str {
        match self.inner.file_format() {
            DataFileFormat::Avro => "avro",
            DataFileFormat::Orc => "orc",
            DataFileFormat::Parquet => "parquet",
            DataFileFormat::Puffin => "puffin",
        }
    }

    /// Returns partition values as a list of Python objects.
    #[getter]
    fn partition(&self, py: Python<'_>) -> PyResult<Vec<Option<Py<PyAny>>>> {
        let partition_fields = self.partition_type.fields();
        let partition_values = self.inner.partition();

        partition_values
            .iter()
            .enumerate()
            .map(|(idx, lit)| {
                match lit {
                    None => Ok(None), // Null partition value is valid
                    Some(l) => {
                        let primitive_literal = l.as_primitive_literal().ok_or_else(|| {
                            PyValueError::new_err(format!(
                                "Partition value at index {} is not a primitive literal",
                                idx
                            ))
                        })?;

                        let field = &partition_fields[idx];

                        match field.field_type.as_ref() {
                            Type::Primitive(prim_type) => {
                                let py_value = literal_to_python(py, prim_type, &primitive_literal)?;
                                Ok(Some(py_value))
                            }
                            other_type => Err(PyValueError::new_err(format!(
                                "Partition field '{}' has non-primitive type '{}'",
                                field.name, other_type
                            ))),
                        }
                    }
                }
            })
            .collect()
    }

    #[getter]
    fn record_count(&self) -> u64 {
        self.inner.record_count()
    }

    #[getter]
    fn file_size_in_bytes(&self) -> u64 {
        self.inner.file_size_in_bytes()
    }

    #[getter]
    fn column_sizes(&self) -> &HashMap<i32, u64> {
        self.inner.column_sizes()
    }

    #[getter]
    fn value_counts(&self) -> &HashMap<i32, u64> {
        self.inner.value_counts()
    }

    #[getter]
    fn null_value_counts(&self) -> &HashMap<i32, u64> {
        self.inner.null_value_counts()
    }

    #[getter]
    fn nan_value_counts(&self) -> &HashMap<i32, u64> {
        self.inner.nan_value_counts()
    }

    #[getter]
    fn upper_bounds(&self) -> HashMap<i32, Vec<u8>> {
        self.inner
            .upper_bounds()
            .iter()
            .map(|(k, v)| (*k, v.to_bytes().unwrap().to_vec()))
            .collect()
    }

    #[getter]
    fn lower_bounds(&self) -> HashMap<i32, Vec<u8>> {
        self.inner
            .lower_bounds()
            .iter()
            .map(|(k, v)| (*k, v.to_bytes().unwrap().to_vec()))
            .collect()
    }

    #[getter]
    fn key_metadata(&self) -> Option<&[u8]> {
        self.inner.key_metadata()
    }

    #[getter]
    fn split_offsets(&self) -> Option<&[i64]> {
        self.inner.split_offsets()
    }

    #[getter]
    fn equality_ids(&self) -> Option<Vec<i32>> {
        self.inner.equality_ids()
    }

    #[getter]
    fn sort_order_id(&self) -> Option<i32> {
        self.inner.sort_order_id()
    }
}

impl PyDataFile {
    /// Create a new PyDataFile with the partition type information needed
    /// for proper type conversion of partition values.
    pub fn new(inner: DataFile, partition_type: Arc<StructType>) -> Self {
        Self { inner, partition_type }
    }
}
