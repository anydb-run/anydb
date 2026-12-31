use rand::Rng;

use crate::Generate;

#[derive(
  Clone, Copy, PartialEq, Debug, bitcode::Encode, bitcode::Decode, icode::Encode, icode::Decode,
)]
pub struct Vector3 {
  pub x: f32,
  pub y: f32,
  pub z: f32,
}

impl Generate for Vector3 {
  fn generate<R: Rng>(rand: &mut R) -> Self {
    Self {
      x: rand.r#gen(),
      y: rand.r#gen(),
      z: rand.r#gen(),
    }
  }
}

#[derive(
  Clone, Copy, PartialEq, Debug, bitcode::Encode, bitcode::Decode, icode::Encode, icode::Decode,
)]
pub struct Triangle {
  pub v0: Vector3,
  pub v1: Vector3,
  pub v2: Vector3,
  pub normal: Vector3,
}

impl Generate for Triangle {
  fn generate<R: Rng>(rand: &mut R) -> Self {
    Self {
      v0: Vector3::generate(rand),
      v1: Vector3::generate(rand),
      v2: Vector3::generate(rand),
      normal: Vector3::generate(rand),
    }
  }
}

#[derive(
  Clone, PartialEq, Debug, bitcode::Encode, bitcode::Decode, icode::Encode, icode::Decode,
)]
pub struct Mesh {
  pub triangles: Vec<Triangle>,
}
