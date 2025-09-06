use serde::Serialize;
use serde::de::DeserializeOwned;
use std::error::Error;

#[cfg(feature = "simd-json")]
pub fn parse<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, Box<dyn Error + Send + Sync>> {
    let v = simd_json::serde::from_slice(bytes)?;
    Ok(v)
}

#[cfg(not(feature = "simd-json"))]
pub fn parse<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, Box<dyn Error + Send + Sync>> {
    let v = serde_json::from_slice(bytes)?;
    Ok(v)
}

#[cfg(feature = "simd-json")]
pub fn to_vec<T: Serialize>(value: &T) -> Result<Vec<u8>, Box<dyn Error + Send + Sync>> {
    let s = simd_json::serde::to_string(value)?;
    Ok(s.into_bytes())
}

#[cfg(not(feature = "simd-json"))]
pub fn to_vec<T: Serialize>(value: &T) -> Result<Vec<u8>, Box<dyn Error + Send + Sync>> {
    let v = serde_json::to_vec(value)?;
    Ok(v)
}

