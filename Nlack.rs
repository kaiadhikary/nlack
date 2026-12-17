//! Nlack native acceleration kernel.
//!
//! Built with rustc --edition=2021 --crate-type cdylib.
//! The caller must pass valid pointers to buffers containing exactly the
//! dimensions declared by rows/cols. Rust cannot introspect C allocation sizes;
//! the Python ctypes wrapper validates and owns all buffers before this call.

use std::slice;

const MAX_ROWS: usize = 1_000_000;
const MAX_COLS: usize = 1_000_000;
const MAX_ELEMENTS: usize = 100_000_000;

#[no_mangle]
pub extern "C" fn nlack_abi_version() -> u32 {
    3
}

#[no_mangle]
pub unsafe extern "C" fn nlack_batch_cosine_similarity(
    query_ptr: *const f64,
    query_len: usize,
    matrix_ptr: *const f64,
    matrix_len: usize,
    rows: usize,
    cols: usize,
    output_ptr: *mut f64,
    output_len: usize,
) -> i32 {
    if query_ptr.is_null() || matrix_ptr.is_null() || output_ptr.is_null() {
        return 1;
    }
    if rows == 0 || cols == 0 {
        return 2;
    }
    if rows > MAX_ROWS || cols > MAX_COLS {
        return 3;
    }
    let total = match rows.checked_mul(cols) {
        Some(value) if value <= MAX_ELEMENTS => value,
        _ => return 3,
    };
    if query_len < cols || matrix_len < total || output_len < rows {
        return 5;
    }

    // SAFETY: caller contract guarantees readable query/matrix buffers and a
    // writable output buffer of the dimensions supplied. Python validates the
    // dimensions, finite values, and owns these buffers for the duration.
    let query = slice::from_raw_parts(query_ptr, cols);
    let matrix = slice::from_raw_parts(matrix_ptr, total);
    let output = slice::from_raw_parts_mut(output_ptr, rows);

    if query.iter().chain(matrix.iter()).any(|v| !v.is_finite()) {
        for score in output.iter_mut() {
            *score = 0.0;
        }
        return 4;
    }

    let query_norm_sq: f64 = query.iter().map(|v| v * v).sum();
    if !query_norm_sq.is_finite() || query_norm_sq <= f64::EPSILON {
        for score in output.iter_mut() {
            *score = 0.0;
        }
        return 0;
    }

    let query_norm = query_norm_sq.sqrt();
    for row in 0..rows {
        let start = row * cols;
        let vector = &matrix[start..start + cols];
        let mut dot = 0.0_f64;
        let mut vector_norm_sq = 0.0_f64;
        for col in 0..cols {
            let value = vector[col];
            dot += query[col] * value;
            vector_norm_sq += value * value;
        }
        output[row] = if !vector_norm_sq.is_finite() || vector_norm_sq <= f64::EPSILON {
            0.0
        } else {
            let score = dot / (query_norm * vector_norm_sq.sqrt());
            if score.is_finite() { score.clamp(-1.0, 1.0) } else { 0.0 }
        };
    }
    0
}
