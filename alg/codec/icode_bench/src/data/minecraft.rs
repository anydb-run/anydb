use rand::Rng;

use crate::{Generate, generate_vec};

macro_rules! both {
  ($($i:item)+) => {$(
    #[derive(PartialEq, Debug, bitcode::Encode, bitcode::Decode, icode::Encode, icode::Decode)]
    $i
  )+};
}

#[derive(
  Clone, Copy, PartialEq, Eq, Debug, bitcode::Encode, bitcode::Decode, icode::Encode, icode::Decode,
)]
#[repr(u8)]
pub enum GameType {
  Survival,
  Creative,
  Adventure,
  Spectator,
}

impl Generate for GameType {
  fn generate<R: Rng>(rand: &mut R) -> Self {
    [
      Self::Survival,
      Self::Creative,
      Self::Adventure,
      Self::Spectator,
    ][rand.gen_range(0..4)]
  }
}

both! {
  #[derive(Clone)]
  pub struct Item {
    pub count: i8,
    pub slot: u8,
    pub id: String,
  }

  pub struct BorrowItem<'a> {
    pub count: i8,
    pub slot: u8,
    pub id: &'a str,
  }

  #[derive(Clone, Copy)]
  pub struct Abilities {
    pub walk_speed: f32,
    pub fly_speed: f32,
    pub may_fly: bool,
    pub flying: bool,
    pub invulnerable: bool,
    pub may_build: bool,
    pub instabuild: bool,
  }

  #[derive(Clone)]
  pub struct Entity {
    pub id: String,
    pub pos: (f64, f64, f64),
    pub motion: (f64, f64, f64),
    pub rotation: (f32, f32),
    pub fall_distance: f32,
    pub fire: u16,
    pub air: u16,
    pub on_ground: bool,
    pub no_gravity: bool,
    pub invulnerable: bool,
    pub portal_cooldown: i32,
    pub uuid: [u32; 4],
    pub custom_name: Option<String>,
    pub custom_name_visible: bool,
    pub silent: bool,
    pub glowing: bool,
  }

  pub struct BorrowEntity<'a> {
    pub id: &'a str,
    pub pos: (f64, f64, f64),
    pub motion: (f64, f64, f64),
    pub rotation: (f32, f32),
    pub fall_distance: f32,
    pub fire: u16,
    pub air: u16,
    pub on_ground: bool,
    pub no_gravity: bool,
    pub invulnerable: bool,
    pub portal_cooldown: i32,
    pub uuid: [u32; 4],
    pub custom_name: Option<&'a str>,
    pub custom_name_visible: bool,
    pub silent: bool,
    pub glowing: bool,
  }

  #[derive(Clone)]
  pub struct RecipeBook {
    pub recipes: Vec<String>,
    pub to_be_displayed: Vec<String>,
    pub is_filtering_craftable: bool,
    pub is_gui_open: bool,
    pub is_furnace_filtering_craftable: bool,
    pub is_furnace_gui_open: bool,
    pub is_blasting_furnace_filtering_craftable: bool,
    pub is_blasting_furnace_gui_open: bool,
    pub is_smoker_filtering_craftable: bool,
    pub is_smoker_gui_open: bool,
  }

  pub struct BorrowRecipeBook<'a> {
    pub recipes: Vec<&'a str>,
    pub to_be_displayed: Vec<&'a str>,
    pub is_filtering_craftable: bool,
    pub is_gui_open: bool,
    pub is_furnace_filtering_craftable: bool,
    pub is_furnace_gui_open: bool,
    pub is_blasting_furnace_filtering_craftable: bool,
    pub is_blasting_furnace_gui_open: bool,
    pub is_smoker_filtering_craftable: bool,
    pub is_smoker_gui_open: bool,
  }

  #[derive(Clone)]
  pub struct Player {
    pub game_type: GameType,
    pub previous_game_type: GameType,
    pub score: i64,
    pub dimension: String,
    pub selected_item_slot: u32,
    pub selected_item: Item,
    pub spawn_dimension: Option<String>,
    pub spawn_x: i64,
    pub spawn_y: i64,
    pub spawn_z: i64,
    pub spawn_forced: Option<bool>,
    pub sleep_timer: u16,
    pub food_exhaustion_level: f32,
    pub food_saturation_level: f32,
    pub food_tick_timer: u32,
    pub xp_level: u32,
    pub xp_p: f32,
    pub xp_total: i32,
    pub xp_seed: i32,
    pub inventory: Vec<Item>,
    pub ender_items: Vec<Item>,
    pub abilities: Abilities,
    pub entered_nether_position: Option<(f64, f64, f64)>,
    pub root_vehicle: Option<([u32; 4], Entity)>,
    pub shoulder_entity_left: Option<Entity>,
    pub shoulder_entity_right: Option<Entity>,
    pub seen_credits: bool,
    pub recipe_book: RecipeBook,
  }

  pub struct BorrowPlayer<'a> {
    pub game_type: GameType,
    pub previous_game_type: GameType,
    pub score: i64,
    pub dimension: &'a str,
    pub selected_item_slot: u32,
    pub selected_item: BorrowItem<'a>,
    pub spawn_dimension: Option<&'a str>,
    pub spawn_x: i64,
    pub spawn_y: i64,
    pub spawn_z: i64,
    pub spawn_forced: Option<bool>,
    pub sleep_timer: u16,
    pub food_exhaustion_level: f32,
    pub food_saturation_level: f32,
    pub food_tick_timer: u32,
    pub xp_level: u32,
    pub xp_p: f32,
    pub xp_total: i32,
    pub xp_seed: i32,
    pub inventory: Vec<BorrowItem<'a>>,
    pub ender_items: Vec<BorrowItem<'a>>,
    pub abilities: Abilities,
    pub entered_nether_position: Option<(f64, f64, f64)>,
    pub root_vehicle: Option<([u32; 4], BorrowEntity<'a>)>,
    pub shoulder_entity_left: Option<BorrowEntity<'a>>,
    pub shoulder_entity_right: Option<BorrowEntity<'a>>,
    pub seen_credits: bool,
    pub recipe_book: BorrowRecipeBook<'a>,
  }

  #[derive(Clone)]
  pub struct Players {
    pub players: Vec<Player>,
  }

  pub struct BorrowPlayers<'a> {
    pub players: Vec<BorrowPlayer<'a>>,
  }
}

impl Generate for Item {
  fn generate<R: Rng>(rng: &mut R) -> Self {
    const IDS: [&str; 8] = [
      "dirt",
      "stone",
      "pickaxe",
      "sand",
      "gravel",
      "shovel",
      "chestplate",
      "steak",
    ];
    Self {
      count: rng.r#gen(),
      slot: rng.r#gen(),
      id: IDS[rng.gen_range(0..IDS.len())].to_string(),
    }
  }
}

impl Generate for Abilities {
  fn generate<R: Rng>(rng: &mut R) -> Self {
    Self {
      walk_speed: rng.r#gen(),
      fly_speed: rng.r#gen(),
      may_fly: rng.gen_bool(0.5),
      flying: rng.gen_bool(0.5),
      invulnerable: rng.gen_bool(0.5),
      may_build: rng.gen_bool(0.5),
      instabuild: rng.gen_bool(0.5),
    }
  }
}

impl Generate for Entity {
  fn generate<R: Rng>(rng: &mut R) -> Self {
    const IDS: [&str; 8] = [
      "cow", "sheep", "zombie", "skeleton", "spider", "creeper", "parrot", "bee",
    ];
    const CUSTOM_NAMES: [&str; 8] = [
      "rainbow", "princess", "steve", "johnny", "missy", "coward", "fairy", "howard",
    ];
    Self {
      id: IDS[rng.gen_range(0..IDS.len())].to_string(),
      pos: Generate::generate(rng),
      motion: Generate::generate(rng),
      rotation: Generate::generate(rng),
      fall_distance: rng.r#gen(),
      fire: rng.r#gen(),
      air: rng.r#gen(),
      on_ground: rng.gen_bool(0.5),
      no_gravity: rng.gen_bool(0.5),
      invulnerable: rng.gen_bool(0.5),
      portal_cooldown: rng.r#gen(),
      uuid: Generate::generate(rng),
      custom_name: <Option<()> as Generate>::generate(rng)
        .map(|_| CUSTOM_NAMES[rng.gen_range(0..CUSTOM_NAMES.len())].to_string()),
      custom_name_visible: rng.gen_bool(0.5),
      silent: rng.gen_bool(0.5),
      glowing: rng.gen_bool(0.5),
    }
  }
}

impl Generate for RecipeBook {
  fn generate<R: Rng>(rng: &mut R) -> Self {
    const RECIPES: [&str; 8] = [
      "pickaxe",
      "torch",
      "bow",
      "crafting table",
      "furnace",
      "shears",
      "arrow",
      "tnt",
    ];
    const MAX_RECIPES: usize = 30;
    const MAX_DISPLAYED_RECIPES: usize = 10;
    Self {
      recipes: generate_vec::<_, ()>(rng, 0..MAX_RECIPES)
        .iter()
        .map(|_| RECIPES[rng.gen_range(0..RECIPES.len())].to_string())
        .collect(),
      to_be_displayed: generate_vec::<_, ()>(rng, 0..MAX_DISPLAYED_RECIPES)
        .iter()
        .map(|_| RECIPES[rng.gen_range(0..RECIPES.len())].to_string())
        .collect(),
      is_filtering_craftable: rng.gen_bool(0.5),
      is_gui_open: rng.gen_bool(0.5),
      is_furnace_filtering_craftable: rng.gen_bool(0.5),
      is_furnace_gui_open: rng.gen_bool(0.5),
      is_blasting_furnace_filtering_craftable: rng.gen_bool(0.5),
      is_blasting_furnace_gui_open: rng.gen_bool(0.5),
      is_smoker_filtering_craftable: rng.gen_bool(0.5),
      is_smoker_gui_open: rng.gen_bool(0.5),
    }
  }
}

impl Generate for Player {
  fn generate<R: Rng>(rng: &mut R) -> Self {
    const DIMENSIONS: [&str; 3] = ["overworld", "nether", "end"];
    const MAX_ITEMS: usize = 40;
    const MAX_ENDER_ITEMS: usize = 27;
    Self {
      game_type: GameType::generate(rng),
      previous_game_type: GameType::generate(rng),
      score: rng.r#gen(),
      dimension: DIMENSIONS[rng.gen_range(0..DIMENSIONS.len())].to_string(),
      selected_item_slot: rng.r#gen(),
      selected_item: Item::generate(rng),
      spawn_dimension: <Option<()> as Generate>::generate(rng)
        .map(|_| DIMENSIONS[rng.gen_range(0..DIMENSIONS.len())].to_string()),
      spawn_x: rng.r#gen(),
      spawn_y: rng.r#gen(),
      spawn_z: rng.r#gen(),
      spawn_forced: Generate::generate(rng),
      sleep_timer: rng.r#gen(),
      food_exhaustion_level: rng.r#gen(),
      food_saturation_level: rng.r#gen(),
      food_tick_timer: rng.r#gen(),
      xp_level: rng.r#gen(),
      xp_p: rng.r#gen(),
      xp_total: rng.r#gen(),
      xp_seed: rng.r#gen(),
      inventory: generate_vec(rng, 0..MAX_ITEMS),
      ender_items: generate_vec(rng, 0..MAX_ENDER_ITEMS),
      abilities: Abilities::generate(rng),
      entered_nether_position: Generate::generate(rng),
      root_vehicle: Generate::generate(rng),
      shoulder_entity_left: Generate::generate(rng),
      shoulder_entity_right: Generate::generate(rng),
      seen_credits: rng.gen_bool(0.5),
      recipe_book: RecipeBook::generate(rng),
    }
  }
}

impl<'a> From<&'a Item> for BorrowItem<'a> {
  fn from(v: &'a Item) -> Self {
    Self {
      count: v.count,
      slot: v.slot,
      id: &v.id,
    }
  }
}

impl<'a> From<&'a Entity> for BorrowEntity<'a> {
  fn from(v: &'a Entity) -> Self {
    Self {
      id: &v.id,
      pos: v.pos,
      motion: v.motion,
      rotation: v.rotation,
      fall_distance: v.fall_distance,
      fire: v.fire,
      air: v.air,
      on_ground: v.on_ground,
      no_gravity: v.no_gravity,
      invulnerable: v.invulnerable,
      portal_cooldown: v.portal_cooldown,
      uuid: v.uuid,
      custom_name: v.custom_name.as_deref(),
      custom_name_visible: v.custom_name_visible,
      silent: v.silent,
      glowing: v.glowing,
    }
  }
}

impl<'a> From<&'a RecipeBook> for BorrowRecipeBook<'a> {
  fn from(v: &'a RecipeBook) -> Self {
    Self {
      recipes: v.recipes.iter().map(String::as_str).collect(),
      to_be_displayed: v.to_be_displayed.iter().map(String::as_str).collect(),
      is_filtering_craftable: v.is_filtering_craftable,
      is_gui_open: v.is_gui_open,
      is_furnace_filtering_craftable: v.is_furnace_filtering_craftable,
      is_furnace_gui_open: v.is_furnace_gui_open,
      is_blasting_furnace_filtering_craftable: v.is_blasting_furnace_filtering_craftable,
      is_blasting_furnace_gui_open: v.is_blasting_furnace_gui_open,
      is_smoker_filtering_craftable: v.is_smoker_filtering_craftable,
      is_smoker_gui_open: v.is_smoker_gui_open,
    }
  }
}

impl<'a> From<&'a Player> for BorrowPlayer<'a> {
  fn from(v: &'a Player) -> Self {
    Self {
      game_type: v.game_type,
      previous_game_type: v.previous_game_type,
      score: v.score,
      dimension: &v.dimension,
      selected_item_slot: v.selected_item_slot,
      selected_item: (&v.selected_item).into(),
      spawn_dimension: v.spawn_dimension.as_deref(),
      spawn_x: v.spawn_x,
      spawn_y: v.spawn_y,
      spawn_z: v.spawn_z,
      spawn_forced: v.spawn_forced,
      sleep_timer: v.sleep_timer,
      food_exhaustion_level: v.food_exhaustion_level,
      food_saturation_level: v.food_saturation_level,
      food_tick_timer: v.food_tick_timer,
      xp_level: v.xp_level,
      xp_p: v.xp_p,
      xp_total: v.xp_total,
      xp_seed: v.xp_seed,
      inventory: v.inventory.iter().map(Into::into).collect(),
      ender_items: v.ender_items.iter().map(Into::into).collect(),
      abilities: v.abilities,
      entered_nether_position: v.entered_nether_position,
      root_vehicle: v.root_vehicle.as_ref().map(|(u, e)| (*u, e.into())),
      shoulder_entity_left: v.shoulder_entity_left.as_ref().map(Into::into),
      shoulder_entity_right: v.shoulder_entity_right.as_ref().map(Into::into),
      seen_credits: v.seen_credits,
      recipe_book: (&v.recipe_book).into(),
    }
  }
}

impl<'a> From<&'a Players> for BorrowPlayers<'a> {
  fn from(v: &'a Players) -> Self {
    Self {
      players: v.players.iter().map(Into::into).collect(),
    }
  }
}
