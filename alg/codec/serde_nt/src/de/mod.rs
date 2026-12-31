//! NestedText deserialization: single-pass streaming state machine [`from_str`] and value tree [`from_value`].

mod access;
mod node;
mod scalar;
mod stream;
mod val;

pub use stream::from_str;
pub use val::from_value;
