/// Helper to parse optional JSON arguments into a typed DAP struct with nice errors.
#[macro_export]
macro_rules! parse_args {
    ($req:expr, $ty:ty, $cmd:expr) => {{
        let v = $req.arguments.clone().unwrap_or(serde_json::Value::Null);
        serde_json::from_value::<$ty>(v)
            .map_err(|e| $crate::DapError::Invalid(format!("invalid {} args: {}", $cmd, e)))
    }};
}

/// Helper to convert a typed response into a serde_json::Value.
#[macro_export]
macro_rules! to_json {
    ($expr:expr) => {{
        serde_json::to_value($expr).expect("serialize response")
    }};
}

