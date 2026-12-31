use rand::{Rng, distributions::WeightedIndex};

use crate::{Generate, generate_vec};

#[derive(
  Copy, Clone, Debug, PartialEq, Eq, bitcode::Encode, bitcode::Decode, icode::Encode, icode::Decode,
)]
#[repr(u8)]
pub enum EntityType {
  ArleighBurke,
  Bismarck,
  Clemenceau,
  Fletcher,
  G5,
  Iowa,
  Kolkata,
  Osa,
  Yasen,
  Zubr,
}

impl EntityType {
  const ALL: [Self; 10] = [
    Self::ArleighBurke,
    Self::Bismarck,
    Self::Clemenceau,
    Self::Fletcher,
    Self::G5,
    Self::Iowa,
    Self::Kolkata,
    Self::Osa,
    Self::Yasen,
    Self::Zubr,
  ];

  fn frequency(self) -> f32 {
    [2.14, 0.52, 0.97, 1.46, 13.16, 1.55, 0.83, 7.25, 4.06, 12.92][self as usize]
  }

  fn is_sub(self) -> bool {
    matches!(self, Self::Yasen)
  }

  fn turret_count(self) -> usize {
    [1, 4, 4, 4, 0, 3, 1, 2, 0, 3][self as usize]
  }

  fn weapon_count(self) -> usize {
    [20, 10, 16, 18, 2, 28, 15, 6, 14, 11][self as usize]
  }
}

impl Generate for EntityType {
  fn generate<R: Rng>(rng: &mut R) -> Self {
    match WeightedIndex::new(Self::ALL.map(Self::frequency)) {
      Ok(index) => Self::ALL[rng.sample(index)],
      Err(_) => Self::ALL[rng.gen_range(0..Self::ALL.len())],
    }
  }
}

fn generate_submerge(rng: &mut impl Rng, t: EntityType) -> bool {
  t.is_sub() && rng.gen_bool(0.9)
}

fn generate_altitude(rng: &mut impl Rng, t: EntityType) -> i8 {
  if generate_submerge(rng, t) {
    rng.gen_range(-120..-35)
  } else {
    0
  }
}

fn generate_velocity(rng: &mut impl Rng) -> i16 {
  const MIN_SPEED: i16 = 140;
  const MAX_SPEED: i16 = 900;
  const REVERSE_SLOW: i16 = 4;
  match rng.gen_range(0..100) {
    0..=79 => rng.gen_range(MIN_SPEED..MAX_SPEED),
    80..=89 => 0,
    _ => rng.gen_range((-MAX_SPEED / REVERSE_SLOW)..(-MIN_SPEED / REVERSE_SLOW)),
  }
}

#[derive(
  Copy, Clone, Debug, PartialEq, bitcode::Encode, bitcode::Decode, icode::Encode, icode::Decode,
)]
pub struct Transform {
  pub altitude: i8,
  pub angle: u16,
  pub position: (f32, f32),
  pub velocity: i16,
}

impl Transform {
  fn generate<R: Rng>(rng: &mut R, t: EntityType) -> Self {
    const RANGE: f32 = 750.0;
    Self {
      altitude: generate_altitude(rng, t),
      angle: rng.r#gen(),
      position: (rng.gen_range(-RANGE..RANGE), rng.gen_range(-RANGE..RANGE)),
      velocity: generate_velocity(rng),
    }
  }
}

#[derive(
  Copy, Clone, Debug, PartialEq, bitcode::Encode, bitcode::Decode, icode::Encode, icode::Decode,
)]
pub struct Guidance {
  pub angle: u16,
  pub submerge: bool,
  pub velocity: i16,
}

impl Guidance {
  fn generate<R: Rng>(rng: &mut R, t: EntityType) -> Self {
    Self {
      angle: rng.r#gen(),
      submerge: generate_submerge(rng, t),
      velocity: generate_velocity(rng),
    }
  }
}

#[derive(
  Clone, Debug, PartialEq, bitcode::Encode, bitcode::Decode, icode::Encode, icode::Decode,
)]
pub struct Contact {
  pub damage: u8,
  pub entity_id: u32,
  pub entity_type: Option<EntityType>,
  pub guidance: Guidance,
  pub player_id: Option<u16>,
  pub reloads: Vec<bool>,
  pub transform: Transform,
  pub turret_angles: Vec<u16>,
}

impl Contact {
  fn generate<R: Rng>(rng: &mut R, player_count: u16) -> Self {
    let entity_count = u32::from(player_count) * 20;
    let entity_type = EntityType::generate(rng);
    let is_visible = rng.gen_bool(0.7);
    Self {
      damage: if is_visible && rng.gen_bool(0.6) {
        0
      } else {
        rng.gen_range(0..200)
      },
      entity_id: rng.gen_range(0..entity_count),
      entity_type: is_visible.then_some(entity_type),
      guidance: Guidance::generate(rng, entity_type),
      player_id: is_visible.then(|| rng.gen_range(0..player_count)),
      reloads: if is_visible {
        let p = rng.gen_range(0.0..1.0);
        (0..entity_type.weapon_count())
          .map(|_| rng.gen_bool(p))
          .collect()
      } else {
        Vec::new()
      },
      transform: Transform::generate(rng, entity_type),
      turret_angles: if is_visible {
        let base_angle: u16 = rng.r#gen();
        (0..entity_type.turret_count())
          .map(|_| {
            if rng.gen_bool(0.75) {
              (base_angle as i16).wrapping_add(rng.gen_range(-200..200)) as u16
            } else {
              rng.r#gen()
            }
          })
          .collect()
      } else {
        Vec::new()
      },
    }
  }
}

#[derive(
  Clone, Debug, PartialEq, bitcode::Encode, bitcode::Decode, icode::Encode, icode::Decode,
)]
pub struct TerrainUpdate {
  pub chunk_id: (i8, i8),
  pub data: Vec<u8>,
}

impl TerrainUpdate {
  fn generate<R: Rng>(rng: &mut R, radius: i8) -> Self {
    let is_new = rng.gen_bool(0.02);
    Self {
      chunk_id: (
        rng.gen_range(-radius..radius),
        rng.gen_range(-radius..radius),
      ),
      data: generate_vec(rng, if is_new { 900..1100 } else { 3..9 }),
    }
  }
}

#[derive(
  Clone, Debug, PartialEq, bitcode::Encode, bitcode::Decode, icode::Encode, icode::Decode,
)]
pub struct Update {
  pub contacts: Vec<Contact>,
  pub score: u32,
  pub world_radius: f32,
  pub terrain_updates: Vec<TerrainUpdate>,
}

impl Generate for Update {
  fn generate<R: Rng>(rng: &mut R) -> Self {
    let player_count = rng.gen_range(200..400) as u16;
    let world_radius = (f32::from(player_count) * 15000.0).sqrt() + rng.gen_range(-50.0..50.0);
    let terrain_radius = (world_radius / 1600.0).ceil() as i8;
    Self {
      contacts: (0..rng.gen_range(20..40))
        .map(|_| Contact::generate(rng, player_count))
        .collect(),
      score: (rng.r#gen::<f32>().powi(4) * 5000.0) as u32 + rng.gen_range(0..50),
      world_radius,
      terrain_updates: (0..rng.gen_range(3..10))
        .map(|_| TerrainUpdate::generate(rng, terrain_radius))
        .collect(),
    }
  }
}

#[derive(
  Clone, Debug, PartialEq, bitcode::Encode, bitcode::Decode, icode::Encode, icode::Decode,
)]
pub struct Updates {
  pub updates: Vec<Update>,
}
