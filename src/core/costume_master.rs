//! Master data for a costume viewer: one file per character with the rows its
//! costumes need, and where each costume originally comes from.
//!
//! A browser cannot load a region's costume tables (over 100 MB of JSON), so
//! [`cut_character_files`] splits them by character. The rows are passed on as
//! they are; Nuverse regions keep a costume's name, character and dates in
//! `costume3dGroups` and its colour's name in `costume3dColors`, and get them
//! put back first. The same rows also go into a smaller file, in columns and
//! without the fields that no viewer reads (see `compact_table`).

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt::Write;
use std::sync::LazyLock;

use chrono::{DateTime, Datelike, NaiveDate};
use regex::Regex;
use serde::de::{DeserializeOwned, IgnoredAny};
use serde::{Deserialize, Serialize};
use sonic_rs::{JsonValueTrait, LazyValue};

use crate::core::compact_table::{array, compact_table};

/// Bumped when the output for unchanged tables changes.
pub(crate) const RULES_VERSION: u32 = 2;

/// The region whose costumes and dates the others are compared with.
pub(crate) const REFERENCE_REGION: &str = "jp";

/// The other regions, as `regions` lists them.
const OTHER_REGIONS: [&str; 4] = ["en", "tw", "kr", "cn"];

/// Tables every character file carries whole.
const SHARED_TABLES: [&str; 3] = [
    "gameCharacters",
    "gameCharacterUnits",
    "gameCharacterUnit3dMotions",
];

/// Tables that tell two regions' costumes apart.
const COSTUME_TABLES: [&str; 4] = [
    "costume3ds",
    "costume3dModels",
    "costume3dGroups",
    "costume3dColors",
];

/// Tables that tell where a costume comes from.
const SOURCE_TABLES: [&str; 8] = [
    "cards",
    "cardSupplies",
    "cardCostume3ds",
    "resourceBoxes",
    "resourceBoxDetails",
    "costume3dShopItems",
    "liveMissionPeriods",
    "liveMissions",
];

/// The rest of what a character file is cut from.
const CHARACTER_TABLES: [&str; 3] = [
    "character3ds",
    "costume3dModelNotAvailablePatterns",
    "costume3dModelDefaultHairs",
];

/// What a viewer reads of the two tables that make up most of a file. The other
/// tables are small enough to go into the compact files whole.
const COMPACT_FIELDS: [(&str, &[&str]); 2] = [
    (
        "costume3ds",
        &[
            "id",
            "costume3dGroupId",
            "name",
            "partType",
            "colorId",
            "colorName",
            "characterId",
            "assetbundleName",
        ],
    ),
    (
        "costume3dModels",
        &[
            "costume3dId",
            "unit",
            "part",
            "headCostume3dAssetbundleType",
            "assetbundleName",
            "colorAssetbundleName",
            "thumbnailAssetbundleName",
        ],
    ),
];

/// Not every region has these.
const OPTIONAL_TABLES: [&str; 3] = ["costume3dGroups", "costume3dColors", "resourceBoxDetails"];

/// Every table read from a region's master data, and whether it must be there.
pub(crate) fn tables() -> impl Iterator<Item = (&'static str, bool)> {
    SHARED_TABLES
        .into_iter()
        .chain(COSTUME_TABLES)
        .chain(SOURCE_TABLES)
        .chain(CHARACTER_TABLES)
        .map(|name| (name, !OPTIONAL_TABLES.contains(&name)))
}

/// Whether [`RegionCostumes`] reads this table of `region`.
pub(crate) fn is_compared(region: &str, table: &str) -> bool {
    COSTUME_TABLES.contains(&table)
        || (region == REFERENCE_REGION && SOURCE_TABLES.contains(&table))
}

/// Whether the files of `region` depend on this table of `other`.
pub(crate) fn depends_on(region: &str, other: &str, table: &str) -> bool {
    region == other || (region != REFERENCE_REGION && is_compared(other, table))
}

#[derive(Debug, thiserror::Error)]
#[error("master table `{table}`: {message}")]
pub(crate) struct CostumeMasterError {
    table: String,
    message: String,
}

/// One region's tables, by name without `.json`, without insignificant
/// whitespace.
#[derive(Default)]
pub(crate) struct MasterTables(HashMap<String, Vec<u8>>);

impl MasterTables {
    pub(crate) fn insert(&mut self, name: &str, json: &[u8]) {
        self.0.insert(name.to_string(), minified(json));
    }

    fn raw(&self, name: &str) -> &[u8] {
        self.0.get(name).map_or(b"[]", Vec::as_slice)
    }

    fn rows<T: DeserializeOwned>(&self, name: &str) -> Result<Vec<T>, CostumeMasterError> {
        parse(name, self.raw(name))
    }
}

fn parse<'a, T: Deserialize<'a>>(
    table: &str,
    json: &'a [u8],
) -> Result<Vec<T>, CostumeMasterError> {
    sonic_rs::from_slice(json).map_err(|error| CostumeMasterError {
        table: table.to_string(),
        message: error.to_string(),
    })
}

/// Drops the whitespace between tokens, so rows can be copied as they are.
fn minified(json: &[u8]) -> Vec<u8> {
    let mut compact = Vec::with_capacity(json.len());
    let (mut in_string, mut escaped) = (false, false);
    for &byte in json {
        if in_string {
            in_string = escaped || byte != b'"';
            escaped = !escaped && byte == b'\\';
        } else if byte.is_ascii_whitespace() {
            continue;
        } else {
            in_string = byte == b'"';
        }
        compact.push(byte);
    }
    compact
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Costume {
    id: i64,
    costume3d_group_id: Option<i64>,
    costume3d_type: Option<String>,
    part_type: Option<String>,
    color_id: Option<i64>,
    character_id: Option<i64>,
    how_to_obtain: Option<String>,
    published_at: Option<i64>,
    archive_published_at: Option<i64>,
    // Only whether the row has them.
    name: Option<IgnoredAny>,
    costume3d_rarity: Option<IgnoredAny>,
    designer: Option<IgnoredAny>,
    archive_display_type: Option<IgnoredAny>,
    color_name: Option<IgnoredAny>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct CostumeGroup<'a> {
    group_id: i64,
    character_id: Option<i64>,
    published_at: Option<i64>,
    archive_published_at: Option<i64>,
    #[serde(borrow)]
    name: Option<LazyValue<'a>>,
    #[serde(borrow)]
    rarity: Option<LazyValue<'a>>,
    #[serde(borrow)]
    designer: Option<LazyValue<'a>>,
    #[serde(borrow)]
    archive_display_type: Option<LazyValue<'a>>,
}

#[derive(Deserialize)]
struct CostumeColor<'a> {
    id: i64,
    #[serde(borrow)]
    name: Option<LazyValue<'a>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct CostumeModel {
    costume3d_id: Option<i64>,
    assetbundle_name: Option<String>,
}

/// The restored costumes of a region, each with its row's text.
struct Costumes {
    rows: Vec<Costume>,
    text: Vec<String>,
}

impl Costumes {
    fn read(tables: &MasterTables) -> Result<Self, CostumeMasterError> {
        let mut rows: Vec<Costume> = tables.rows("costume3ds")?;
        let raw: Vec<LazyValue> = parse("costume3ds", tables.raw("costume3ds"))?;
        let groups: Vec<CostumeGroup> = parse("costume3dGroups", tables.raw("costume3dGroups"))?;
        let groups: HashMap<_, _> = groups.iter().map(|group| (group.group_id, group)).collect();
        let colors: Vec<CostumeColor> = parse("costume3dColors", tables.raw("costume3dColors"))?;
        let colors: HashMap<_, _> = colors.iter().map(|color| (color.id, &color.name)).collect();
        let text = rows
            .iter_mut()
            .zip(&raw)
            .map(|(row, raw)| {
                let group = row.costume3d_group_id.and_then(|id| groups.get(&id));
                let color = row.color_id.and_then(|id| colors.get(&id));
                let extra = restore(row, group.copied(), color.and_then(|name| name.as_ref()));
                let raw = raw.as_raw_str();
                match raw.strip_suffix('}') {
                    Some(open) => format!("{open}{extra}}}"),
                    None => raw.to_string(),
                }
            })
            .collect();
        Ok(Self { rows, text })
    }
}

/// Fills a row's missing fields from its group and colour. Returns them as the
/// text to add to the row.
fn restore(row: &mut Costume, group: Option<&CostumeGroup>, color: Option<&LazyValue>) -> String {
    let mut extra = String::new();
    let mut add = |missing: bool, field: &str, value: Option<&dyn std::fmt::Display>| {
        if let Some(value) = value.filter(|_| missing) {
            // Writing to a string does not fail.
            let _ = write!(extra, ",\"{field}\":{value}");
        }
    };
    if let Some(group) = group {
        let raw = |value: &Option<LazyValue>| {
            let value = value.as_ref().filter(|value| !value.is_null());
            value.map(|value| value.as_raw_str().to_string())
        };
        let texts = [
            (row.name.is_none(), "name", raw(&group.name)),
            (
                row.costume3d_rarity.is_none(),
                "costume3dRarity",
                raw(&group.rarity),
            ),
            (row.designer.is_none(), "designer", raw(&group.designer)),
            (
                row.archive_display_type.is_none(),
                "archiveDisplayType",
                raw(&group.archive_display_type),
            ),
        ];
        for (missing, field, value) in &texts {
            add(*missing, field, value.as_ref().map(|value| value as _));
        }
        let numbers = [
            (&mut row.character_id, "characterId", group.character_id),
            (&mut row.published_at, "publishedAt", group.published_at),
            (
                &mut row.archive_published_at,
                "archivePublishedAt",
                group.archive_published_at,
            ),
        ];
        for (own, field, value) in numbers {
            add(own.is_none(), field, value.as_ref().map(|value| value as _));
            *own = own.or(value);
        }
    }
    let color = color
        .filter(|name| !name.is_null())
        .map(LazyValue::as_raw_str);
    add(
        row.color_name.is_none(),
        "colorName",
        color.as_ref().map(|value| value as _),
    );
    extra
}

/// Where a costume originally comes from. A costume with rows from several
/// sources has the first of them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(rename_all = "lowercase")]
enum Source {
    /// A series that a card brings, with the copies other characters can make.
    Card,
    /// Owned from the start.
    Initial,
    /// Made in the costume shop.
    Shop,
    /// Given by a gacha directly.
    Gacha,
    /// The premium track of a monthly pass.
    Pass,
    /// Sold in a pack.
    Pack,
    /// Event exchanges, presents and login bonuses.
    Event,
    Other,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "lowercase")]
enum CardSupply {
    Normal,
    Limited,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct Origin {
    source: Source,
    card_supply: Option<CardSupply>,
    /// Whose card brings it, or who owns it from the start.
    character: Option<i64>,
    year: Option<i32>,
}

/// A row of `costume3dSources`.
#[derive(Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
struct CostumeSource {
    costume3d_id: i64,
    source: Source,
    #[serde(skip_serializing_if = "Option::is_none")]
    card_supply: Option<CardSupply>,
    #[serde(skip_serializing_if = "Option::is_none")]
    origin_character_id: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    year: Option<i32>,
    /// The regions that have a costume the reference region does not.
    #[serde(skip_serializing_if = "Option::is_none")]
    regions: Option<Vec<&'static str>>,
    /// When the region releases a costume that was not out yet.
    #[serde(skip_serializing_if = "Option::is_none")]
    release_at: Option<i64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Card {
    id: i64,
    character_id: Option<i64>,
    prefix: Option<String>,
    release_at: Option<i64>,
    card_supply_id: Option<i64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct CardSupplyRow {
    id: i64,
    card_supply_type: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct CardCostume {
    card_id: Option<i64>,
    costume3d_id: Option<i64>,
}

#[derive(Deserialize)]
struct ResourceBox {
    #[serde(default)]
    details: Vec<ResourceBoxDetail>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ResourceBoxDetail {
    resource_type: Option<String>,
    resource_id: Option<i64>,
    resource_box_purpose: Option<String>,
    resource_box_id: Option<i64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ShopItem {
    start_at: Option<i64>,
    body_costume3d_id: Option<i64>,
    head_costume3d_id: Option<i64>,
    hair_costume3d_id: Option<i64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct LiveMissionPeriod {
    id: i64,
    start_at: Option<i64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct LiveMission {
    live_mission_type: Option<String>,
    live_mission_period_id: Option<i64>,
    #[serde(default, alias = "liveMissionRewards")]
    rewards: Vec<LiveMissionReward>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct LiveMissionReward {
    resource_box_id: Option<i64>,
}

/// Group ids above 1000 name a card's series by their thousands: 29001 is
/// Ichika's costume of series 29 and 29002 Saki's.
type Series = Option<(bool, i64)>;

fn series(group: Option<i64>) -> Series {
    group.map(|id| {
        if id > 1000 {
            (true, id / 1000)
        } else {
            (false, id)
        }
    })
}

fn year(milliseconds: i64) -> Option<i32> {
    DateTime::from_timestamp_millis(milliseconds).map(|date| date.year())
}

/// A date the master data sets, as opposed to 0.
fn date(milliseconds: Option<i64>) -> Option<i64> {
    milliseconds.filter(|&milliseconds| milliseconds != 0)
}

/// When a costume with no dated source came out, by its own row.
fn own_date(row: &Costume) -> Option<i64> {
    /// The archive dates costumes from before it existed in 2009, and those not
    /// scheduled yet in 2099.
    const REAL: std::ops::Range<i64> = 1_262_304_000_000..4_000_000_000_000;
    static BRACKETED: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"\[(\d{4})[/.-](\d{1,2})[/.-](\d{1,2})").expect("the pattern is valid")
    });

    let written = BRACKETED
        .captures(row.how_to_obtain.as_deref().unwrap_or_default())
        .and_then(|date| {
            let number = |group: usize| date[group].parse::<u32>().ok();
            NaiveDate::from_ymd_opt(date[1].parse().ok()?, number(2)?, number(3)?)
        })
        .and_then(|date| date.and_hms_opt(0, 0, 0))
        .map(|date| date.and_utc().timestamp_millis());
    let real = |date: Option<i64>| date.filter(|date| REAL.contains(date));
    written
        .or_else(|| real(row.archive_published_at))
        .or_else(|| real(row.published_at))
}

/// Works out the origin of every costume from one region's tables.
fn classify(
    tables: &MasterTables,
    costumes: &[Costume],
) -> Result<HashMap<i64, Origin>, CostumeMasterError> {
    static TRAINED_CARD: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"「\[([^\]]+)\]").expect("the pattern is valid"));

    let cards: Vec<Card> = tables.rows("cards")?;
    let cards_by_id: HashMap<_, _> = cards.iter().map(|card| (card.id, card)).collect();
    let cards_by_prefix: HashMap<_, _> = cards
        .iter()
        .map(|card| ((card.character_id, card.prefix.as_deref()), card))
        .collect();
    let supplies: HashMap<i64, Option<String>> = tables
        .rows::<CardSupplyRow>("cardSupplies")?
        .into_iter()
        .map(|supply| (supply.id, supply.card_supply_type))
        .collect();
    let by_id: HashMap<_, _> = costumes.iter().map(|row| (row.id, row)).collect();
    let first_card = cards.iter().filter_map(|card| date(card.release_at)).min();

    let mut details: Vec<ResourceBoxDetail> = tables.rows("resourceBoxDetails")?;
    if details.is_empty() {
        let boxes: Vec<ResourceBox> = tables.rows("resourceBoxes")?;
        details = boxes.into_iter().flat_map(|each| each.details).collect();
    }
    details.retain(|detail| detail.resource_type.as_deref() == Some("costume_3d"));
    let mut purposes: HashMap<i64, HashSet<&str>> = HashMap::new();
    let mut mission_boxes: HashMap<i64, Vec<i64>> = HashMap::new();
    for detail in &details {
        let (Some(costume), Some(purpose)) = (detail.resource_id, &detail.resource_box_purpose)
        else {
            continue;
        };
        purposes.entry(costume).or_default().insert(purpose);
        if let Some(id) = detail
            .resource_box_id
            .filter(|_| purpose == "mission_reward")
        {
            mission_boxes.entry(id).or_default().push(costume);
        }
    }

    // The card that brings each series: the first one released.
    let mut series_cards: HashMap<Series, &Card> = HashMap::new();
    for link in tables.rows::<CardCostume>("cardCostume3ds")? {
        let row = link.costume3d_id.and_then(|id| by_id.get(&id));
        let card = link.card_id.and_then(|id| cards_by_id.get(&id));
        let (Some(row), Some(card)) = (row, card) else {
            continue;
        };
        let best = series_cards
            .entry(series(row.costume3d_group_id))
            .or_insert(card);
        if card.release_at.unwrap_or(0) < best.release_at.unwrap_or(0) {
            *best = card;
        }
    }
    // A reward for training a card has no such link; its row names the card.
    for row in costumes {
        let how = row.how_to_obtain.as_deref().unwrap_or_default();
        let card = TRAINED_CARD.captures(how).and_then(|name| {
            cards_by_prefix.get(&(row.character_id, name.get(1).map(|m| m.as_str())))
        });
        if let Some(card) = card {
            series_cards
                .entry(series(row.costume3d_group_id))
                .or_insert(card);
        }
    }
    let has_any = |costume: i64, wanted: &[&str]| {
        purposes
            .get(&costume)
            .is_some_and(|purposes| wanted.iter().any(|purpose| purposes.contains(purpose)))
    };
    let rewarded_series: HashSet<Series> = costumes
        .iter()
        .filter(|row| has_any(row.id, &["master_lesson_reward", "special_training_reward"]))
        .map(|row| series(row.costume3d_group_id))
        .collect();

    let mut shop_dates: HashMap<i64, Option<i64>> = HashMap::new();
    for item in tables.rows::<ShopItem>("costume3dShopItems")? {
        let sold = [
            item.body_costume3d_id,
            item.head_costume3d_id,
            item.hair_costume3d_id,
        ];
        for costume in sold.into_iter().flatten().filter(|&id| id != 0) {
            shop_dates.insert(costume, date(item.start_at));
        }
    }
    let periods: HashMap<_, _> = tables
        .rows::<LiveMissionPeriod>("liveMissionPeriods")?
        .into_iter()
        .map(|period| (period.id, date(period.start_at)))
        .collect();
    let mut pass_dates: HashMap<i64, Option<i64>> = HashMap::new();
    for mission in tables.rows::<LiveMission>("liveMissions")? {
        if mission.live_mission_type.as_deref() != Some("premium") {
            continue;
        }
        let start = mission
            .live_mission_period_id
            .and_then(|id| periods.get(&id).copied().flatten());
        let boxes = mission
            .rewards
            .iter()
            .filter_map(|reward| reward.resource_box_id);
        for costume in boxes.filter_map(|id| mission_boxes.get(&id)).flatten() {
            pass_dates.entry(*costume).or_insert(start);
        }
    }

    let evidence = |row: &Costume| -> (Source, Option<i64>) {
        const EVENT: [&str; 4] = [
            "material_exchange",
            "gift_detail",
            "login_bonus",
            "event_mission_selectable_reward",
        ];
        let how = row.how_to_obtain.as_deref().unwrap_or_default();
        if row.costume3d_type.as_deref() == Some("default") || how.contains("最初から所持") {
            (Source::Initial, first_card)
        } else if let Some(&start) = shop_dates.get(&row.id) {
            // The shop's first items are dated before the region opened.
            (
                Source::Shop,
                start.map(|start| start.max(first_card.unwrap_or(start))),
            )
        } else if has_any(row.id, &["gacha_extra"]) {
            (Source::Gacha, None)
        } else if pass_dates.contains_key(&row.id) || has_any(row.id, &["live_mission_pass"]) {
            (Source::Pass, pass_dates.get(&row.id).copied().flatten())
        } else if has_any(row.id, &EVENT) {
            (Source::Event, None)
        } else if has_any(row.id, &["billing_shop_item", "billing_shop_item_bonus"]) {
            (Source::Pack, None)
        } else {
            (Source::Other, None)
        }
    };

    // One origin for every part and colour of a character's costume.
    let mut groups: HashMap<_, Vec<&Costume>> = HashMap::new();
    for row in costumes {
        groups
            .entry((row.character_id, row.costume3d_group_id))
            .or_default()
            .push(row);
    }
    let mut origins = HashMap::with_capacity(costumes.len());
    for ((character, group), rows) in groups {
        let key = series(group);
        let card = series_cards.get(&key);
        let origin = if card.is_some() || rewarded_series.contains(&key) {
            let supply = card
                .and_then(|card| supplies.get(&card.card_supply_id?))
                .and_then(Option::as_deref);
            Origin {
                source: Source::Card,
                card_supply: supply.map(|supply| match supply {
                    "normal" => CardSupply::Normal,
                    _ => CardSupply::Limited,
                }),
                character: card.and_then(|card| card.character_id),
                year: card.and_then(|card| date(card.release_at)).and_then(year),
            }
        } else {
            let found: Vec<_> = rows.iter().map(|row| evidence(row)).collect();
            let source = found
                .iter()
                .map(|(source, _)| *source)
                .min()
                .unwrap_or(Source::Other);
            let first = found
                .iter()
                .filter(|(each, _)| *each == source)
                .filter_map(|(_, date)| *date)
                .min()
                .or_else(|| rows.iter().filter_map(|row| own_date(row)).min());
            Origin {
                source,
                card_supply: None,
                character: character.filter(|_| source == Source::Initial),
                year: first.and_then(year),
            }
        };
        origins.extend(rows.iter().map(|row| (row.id, origin)));
    }
    Ok(origins)
}

/// A costume across regions, which number some of them differently: its model,
/// colour and part.
type ModelKey = (String, Option<i64>, Option<String>);

struct IndexedCostume {
    character: Option<i64>,
    color: Option<i64>,
    part: Option<String>,
    keys: BTreeSet<ModelKey>,
}

/// What it takes to find another region's costumes in this one.
pub(crate) struct RegionCostumes {
    costumes: BTreeMap<i64, IndexedCostume>,
    by_key: HashMap<ModelKey, BTreeSet<i64>>,
    /// Only for the reference region.
    origins: HashMap<i64, Origin>,
}

impl RegionCostumes {
    pub(crate) fn read(region: &str, tables: &MasterTables) -> Result<Self, CostumeMasterError> {
        let rows = Costumes::read(tables)?.rows;
        let mut index = Self::new(&rows, tables)?;
        if region == REFERENCE_REGION {
            index.origins = classify(tables, &rows)?;
        }
        Ok(index)
    }

    fn new(rows: &[Costume], tables: &MasterTables) -> Result<Self, CostumeMasterError> {
        let mut costumes: BTreeMap<_, _> = rows
            .iter()
            .map(|row| {
                let costume = IndexedCostume {
                    character: row.character_id,
                    color: row.color_id,
                    part: row.part_type.clone(),
                    keys: BTreeSet::new(),
                };
                (row.id, costume)
            })
            .collect();
        let mut by_key: HashMap<ModelKey, BTreeSet<i64>> = HashMap::new();
        for model in tables.rows::<CostumeModel>("costume3dModels")? {
            let (Some(id), Some(bundle)) = (model.costume3d_id, model.assetbundle_name) else {
                continue;
            };
            let Some(costume) = costumes.get_mut(&id).filter(|_| !bundle.is_empty()) else {
                continue;
            };
            let key = (bundle, costume.color, costume.part.clone());
            by_key.entry(key.clone()).or_default().insert(id);
            costume.keys.insert(key);
        }
        Ok(Self {
            costumes,
            by_key,
            origins: HashMap::new(),
        })
    }

    /// The costumes here that are another region's costume `id`.
    fn find(&self, id: i64, theirs: &IndexedCostume) -> BTreeSet<i64> {
        let none = BTreeSet::new();
        let mut sets = theirs
            .keys
            .iter()
            .map(|key| self.by_key.get(key).unwrap_or(&none));
        let found = match sets.next() {
            Some(first) => {
                let sets: Vec<_> = sets.collect();
                let common: BTreeSet<_> = first
                    .iter()
                    .filter(|id| sets.iter().all(|set| set.contains(id)))
                    .copied()
                    .collect();
                if common.is_empty() {
                    first
                        .iter()
                        .chain(sets.into_iter().flatten())
                        .copied()
                        .collect()
                } else {
                    common
                }
            }
            // Without a model only the number is left to go by.
            None => self
                .costumes
                .get(&id)
                .filter(|own| own.part == theirs.part && own.color == theirs.color)
                .map(|_| BTreeSet::from([id]))
                .unwrap_or_default(),
        };
        let same_character: BTreeSet<_> = found
            .iter()
            .filter(|id| self.costumes[*id].character == theirs.character)
            .copied()
            .collect();
        if same_character.is_empty() {
            found
        } else {
            same_character
        }
    }

    /// The origin most of these costumes have.
    fn common_origin(&self, costumes: &BTreeSet<i64>) -> Option<Origin> {
        let mut counts: Vec<(Origin, usize)> = Vec::new();
        for origin in costumes.iter().filter_map(|id| self.origins.get(id)) {
            match counts.iter_mut().find(|(each, _)| each == origin) {
                Some((_, count)) => *count += 1,
                None => counts.push((*origin, 1)),
            }
        }
        let most = counts.iter().map(|(_, count)| *count).max()?;
        let origin = counts.into_iter().find(|(_, count)| *count == most);
        origin.map(|(origin, _)| origin)
    }
}

/// The sources of a region's costumes. One that the reference region also has
/// takes its values, so that a filter by year finds the same costumes in every
/// region.
fn costume_sources(
    region: &str,
    tables: &MasterTables,
    rows: &[Costume],
    regions: &BTreeMap<String, RegionCostumes>,
    now: i64,
) -> Result<HashMap<i64, CostumeSource>, CostumeMasterError> {
    let own = classify(tables, rows)?;
    let index = RegionCostumes::new(rows, tables)?;
    let reference = regions
        .get(REFERENCE_REGION)
        .filter(|_| region != REFERENCE_REGION);
    let mut sources = HashMap::with_capacity(rows.len());
    for row in rows {
        let costume = &index.costumes[&row.id];
        let shared = reference
            .and_then(|reference| reference.common_origin(&reference.find(row.id, costume)));
        let only_in = (reference.is_some() && shared.is_none()).then(|| {
            let has = |other: &str| {
                other == region
                    || regions
                        .get(other)
                        .is_some_and(|other| !other.find(row.id, costume).is_empty())
            };
            OTHER_REGIONS
                .into_iter()
                .filter(|other| has(other))
                .collect()
        });
        let origin = shared.unwrap_or(own[&row.id]);
        // One past date is enough: some regions put 2099 into the other. The
        // costumes owned from the start are out whatever their dates say.
        let release = [date(row.published_at), date(row.archive_published_at)]
            .into_iter()
            .flatten()
            .min()
            .filter(|&release| release > now && origin.source != Source::Initial);
        sources.insert(
            row.id,
            CostumeSource {
                costume3d_id: row.id,
                source: origin.source,
                card_supply: origin.card_supply,
                origin_character_id: origin.character,
                year: origin.year,
                regions: only_in,
                release_at: release,
            },
        );
    }
    Ok(sources)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Preset {
    character_id: Option<i64>,
    body_costume3d_id: Option<i64>,
    head_costume3d_id: Option<i64>,
    hair_costume3d_id: Option<i64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct HeadRow {
    head_costume3d_id: Option<i64>,
}

#[derive(Deserialize)]
struct GameCharacter {
    id: i64,
}

/// A table's rows, each parsed and as text.
fn rows_with_text<'a, T: DeserializeOwned>(
    tables: &'a MasterTables,
    name: &str,
) -> Result<Vec<(T, LazyValue<'a>)>, CostumeMasterError> {
    let rows: Vec<T> = tables.rows(name)?;
    let text: Vec<LazyValue> = parse(name, tables.raw(name))?;
    Ok(rows.into_iter().zip(text).collect())
}

/// A character's rows, as JSON.
pub(crate) struct CharacterFile {
    /// `{"version": .., "<table>": [rows]}`.
    pub(crate) rows: Vec<u8>,
    /// `{"<table>": <columns>}`. Without the version, which changes more often
    /// than a character's rows do.
    pub(crate) compact: Vec<u8>,
}

fn compact(table: &str, rows: &[Cow<str>]) -> Result<String, CostumeMasterError> {
    let fields = COMPACT_FIELDS.iter().find(|(name, _)| *name == table);
    let rows = rows.iter().map(AsRef::as_ref);
    let columns = compact_table(rows, fields.map(|(_, fields)| *fields));
    let columns = columns.map_err(|error| CostumeMasterError {
        table: table.to_string(),
        message: error.to_string(),
    })?;
    Ok(format!("\"{table}\":{columns}"))
}

/// Cuts a region's tables into one file per character, by character id.
/// `regions` holds the costumes of the regions to compare with.
pub(crate) fn cut_character_files(
    region: &str,
    data_version: &str,
    tables: &MasterTables,
    regions: &BTreeMap<String, RegionCostumes>,
    now: i64,
) -> Result<BTreeMap<i64, CharacterFile>, CostumeMasterError> {
    let encode = |error: sonic_rs::Error| CostumeMasterError {
        table: "costume3dSources".to_string(),
        message: error.to_string(),
    };
    let costumes = Costumes::read(tables)?;
    let sources = costume_sources(region, tables, &costumes.rows, regions, now)?;
    let presets = rows_with_text::<Preset>(tables, "character3ds")?;
    let models = rows_with_text::<CostumeModel>(tables, "costume3dModels")?;
    let excluded = rows_with_text::<HeadRow>(tables, "costume3dModelNotAvailablePatterns")?;
    let hairs = rows_with_text::<HeadRow>(tables, "costume3dModelDefaultHairs")?;
    let mut shared = String::new();
    let mut shared_columns = Vec::new();
    for table in SHARED_TABLES {
        let text = String::from_utf8_lossy(tables.raw(table));
        // Writing to a string does not fail.
        let _ = write!(shared, "\"{table}\":{text},");
        let rows: Vec<LazyValue> = parse(table, tables.raw(table))?;
        let rows: Vec<_> = rows.iter().map(LazyValue::as_raw_cow).collect();
        shared_columns.push(compact(table, &rows)?);
    }

    let mut files = BTreeMap::new();
    for GameCharacter { id: character } in tables.rows("gameCharacters")? {
        let own_presets: Vec<_> = presets
            .iter()
            .filter(|(preset, _)| preset.character_id == Some(character))
            .collect();
        // A preset can wear another character's parts.
        let mut wanted: HashSet<i64> = own_presets
            .iter()
            .flat_map(|(preset, _)| {
                [
                    preset.body_costume3d_id,
                    preset.head_costume3d_id,
                    preset.hair_costume3d_id,
                ]
            })
            .flatten()
            .collect();
        let own = costumes
            .rows
            .iter()
            .filter(|row| row.character_id == Some(character));
        wanted.extend(own.map(|row| row.id));
        let is_wanted = |id: Option<i64>| id.is_some_and(|id| wanted.contains(&id));
        let heads = |rows: &[(HeadRow, LazyValue)]| -> Vec<Cow<str>> {
            let rows = rows
                .iter()
                .filter(|(row, _)| is_wanted(row.head_costume3d_id));
            rows.map(|(_, text)| Cow::Owned(text.as_raw_str().to_string()))
                .collect()
        };

        let worn: Vec<_> = costumes
            .rows
            .iter()
            .zip(&costumes.text)
            .filter(|(row, _)| wanted.contains(&row.id))
            .collect();
        let origins = worn.iter().filter_map(|(row, _)| sources.get(&row.id));
        let origins = origins.map(|origin| sonic_rs::to_string(origin).map(Cow::Owned));
        let worn_models = models
            .iter()
            .filter(|(model, _)| is_wanted(model.costume3d_id));
        let parts: [(&str, Vec<Cow<str>>); 6] = [
            (
                "character3ds",
                own_presets
                    .iter()
                    .map(|(_, text)| text.as_raw_cow())
                    .collect(),
            ),
            (
                "costume3ds",
                worn.iter()
                    .map(|(_, text)| Cow::Borrowed(text.as_str()))
                    .collect(),
            ),
            (
                "costume3dModels",
                worn_models.map(|(_, text)| text.as_raw_cow()).collect(),
            ),
            ("costume3dModelNotAvailablePatterns", heads(&excluded)),
            ("costume3dModelDefaultHairs", heads(&hairs)),
            (
                "costume3dSources",
                origins.collect::<Result<_, _>>().map_err(encode)?,
            ),
        ];
        let version = sonic_rs::to_string(data_version).map_err(encode)?;
        let mut file = format!("{{\"version\":{version},{shared}");
        let mut columns = shared_columns.clone();
        for (index, (name, rows)) in parts.iter().enumerate() {
            let separator = if index > 0 { "," } else { "" };
            let text = array(rows.iter().map(AsRef::as_ref));
            let _ = write!(file, "{separator}\"{name}\":{text}");
            columns.push(compact(name, rows)?);
        }
        file.push('}');
        let file = CharacterFile {
            rows: file.into_bytes(),
            compact: format!("{{{}}}", columns.join(",")).into_bytes(),
        };
        files.insert(character, file);
    }
    Ok(files)
}

#[cfg(test)]
mod tests {
    use super::*;

    use sonic_rs::{JsonContainerTrait, Value};

    /// 2021-06-01, 2022-01-01, 2024-01-01 and 2099-01-01.
    const JUNE_2021: i64 = 1_622_505_600_000;
    const Y2022: i64 = 1_640_995_200_000;
    const NOW: i64 = 1_704_067_200_000;
    const Y2099: i64 = 4_070_908_800_000;

    fn tables(rows: &[(&str, String)]) -> MasterTables {
        let mut tables = MasterTables::default();
        for (name, json) in rows {
            tables.insert(name, json.as_bytes());
        }
        tables
    }

    fn models(rows: &[(i64, &str)]) -> (&'static str, String) {
        let rows = rows.iter().map(|(id, bundle)| {
            format!(r#"{{"id":1, "costume3dId":{id}, "assetbundleName":"{bundle}"}}"#)
        });
        let rows: Vec<_> = rows.collect();
        ("costume3dModels", array(rows.iter().map(String::as_str)))
    }

    /// One body row of character 1.
    fn costume(id: i64, group: i64, extra: &str) -> String {
        format!(
            r#"{{"id":{id},"costume3dGroupId":{group},"characterId":1,"partType":"body","colorId":1,"name":"\"C\" {id}"{extra}}}"#
        )
    }

    fn costumes(rows: &[String]) -> (&'static str, String) {
        ("costume3ds", array(rows.iter().map(String::as_str)))
    }

    fn cut(
        region: &str,
        tables: &MasterTables,
        others: &[(&str, &MasterTables)],
    ) -> BTreeMap<i64, Value> {
        let own = [(region, tables)];
        let regions = others.iter().chain(&own).map(|(name, tables)| {
            let costumes = RegionCostumes::read(name, tables).unwrap();
            ((*name).to_string(), costumes)
        });
        cut_character_files(region, "7.2.0", tables, &regions.collect(), NOW)
            .unwrap()
            .into_iter()
            .map(|(character, file)| (character, sonic_rs::from_slice(&file.rows).unwrap()))
            .collect()
    }

    #[test]
    fn a_compact_file_has_the_same_rows_in_columns() {
        let rows: Vec<_> = [10, 11, 13, 14]
            .map(|id| costume(id, id / 2, r#","colorName":"Red","seq":7"#))
            .into();
        let tables = tables(&[
            costumes(&rows),
            models(&[(10, "body_a"), (11, "body_b"), (13, "body_c")]),
            ("gameCharacters", r#"[{"id":1},{"id":2}]"#.to_string()),
        ]);
        let regions = BTreeMap::from([(
            REFERENCE_REGION.to_string(),
            RegionCostumes::read(REFERENCE_REGION, &tables).unwrap(),
        )]);
        let files = cut_character_files("jp", "7.2.0", &tables, &regions, NOW).unwrap();
        let file: Value = sonic_rs::from_slice(&files[&1].compact).unwrap();
        let text = |value: &Value| sonic_rs::to_string(value).unwrap();

        // Without the version, and without the fields that nobody reads.
        assert!(file.get("version").is_none());
        assert_eq!(
            text(&file["costume3ds"]),
            concat!(
                r#"{"__ENUM__":{"partType":["body"],"colorName":["Red"]},"#,
                r#""__DELTA__":{"id":true},"id":[10,1,2,1],"costume3dGroupId":[5,5,6,7],"#,
                r#""characterId":[1,1,1,1],"partType":[0,0,0,0],"colorId":[1,1,1,1],"#,
                r#""name":["\"C\" 10","\"C\" 11","\"C\" 13","\"C\" 14"],"colorName":[0,0,0,0]}"#
            )
        );
        assert_eq!(
            text(&file["costume3dModels"]),
            concat!(
                r#"{"__ENUM__":{},"__DELTA__":{"costume3dId":true},"costume3dId":[10,1,2],"#,
                r#""assetbundleName":["body_a","body_b","body_c"]}"#
            )
        );
        assert_eq!(
            text(&file["gameCharacters"]),
            r#"{"__ENUM__":{},"id":[1,2]}"#
        );
        assert_eq!(text(&file["character3ds"]), "[]");
        assert!(file["costume3dSources"]["costume3dId"].is_array());
        let other: Value = sonic_rs::from_slice(&files[&2].compact).unwrap();
        assert_eq!(text(&other["costume3ds"]), "[]");
    }

    /// The origins in a file, by costume, without the costume's id.
    fn sources(file: &Value) -> BTreeMap<i64, String> {
        let rows = file["costume3dSources"].as_array().unwrap();
        rows.iter()
            .map(|row| {
                let id = row["costume3dId"].as_i64().unwrap();
                let text = sonic_rs::to_string(row).unwrap();
                let text = text.replace(&format!("{{\"costume3dId\":{id},"), "");
                (id, text.trim_end_matches('}').replace('"', ""))
            })
            .collect()
    }

    fn ids(file: &Value, table: &str, field: &str) -> Vec<i64> {
        let rows = file[table].as_array().unwrap();
        rows.iter()
            .map(|row| row[field].as_i64().unwrap())
            .collect()
    }

    fn cards() -> [(&'static str, String); 4] {
        let card = |id: i64, character: i64, prefix: &str, release: i64, supply: i64| {
            format!(
                r#"{{"id":{id},"characterId":{character},"prefix":"{prefix}","releaseAt":{release},"cardSupplyId":{supply}}}"#
            )
        };
        let cards = [
            card(1, 1, "first", JUNE_2021, 1),
            card(2, 2, "limited", Y2022, 2),
            card(3, 1, "trained", Y2022, 1),
        ];
        [
            ("gameCharacters", r#"[{"id":1},{"id":2}]"#.to_string()),
            ("cards", array(cards.iter().map(String::as_str))),
            (
                "cardSupplies",
                r#"[{"id":1,"cardSupplyType":"normal"},{"id":2,"cardSupplyType":"term_limited"}]"#
                    .to_string(),
            ),
            (
                "cardCostume3ds",
                r#"[{"cardId":2,"costume3dId":10},{"cardId":3,"costume3dId":10},{"cardId":1,"costume3dId":404}]"#
                    .to_string(),
            ),
        ]
    }

    #[test]
    fn a_costume_has_the_first_of_its_origins() {
        let detail = |costume: i64, purpose: &str, id: i64| {
            format!(
                r#"{{"resourceType":"costume_3d","resourceId":{costume},"resourceBoxPurpose":"{purpose}","resourceBoxId":{id}}}"#
            )
        };
        let details = [
            detail(12, "special_training_reward", 1),
            detail(22, "gacha_extra", 1),
            detail(23, "mission_reward", 7),
            detail(24, "billing_shop_item", 1),
            detail(25, "billing_shop_item", 1),
            detail(25, "login_bonus", 1),
            r#"{"resourceType":"costume_3d"}"#.to_string(),
            r#"{"resourceType":"jewel","resourceId":26}"#.to_string(),
        ];
        let details = array(details.iter().map(String::as_str));
        let mut rows = cards().to_vec();
        rows.extend([
            costumes(&[
                // The series of a card, also for the costume of another group in it.
                costume(10, 5001, ""),
                costume(11, 5002, ""),
                // Rewards for training: with the card's name, and without one.
                costume(12, 6001, ""),
                costume(13, 7001, r#","howToObtain":"「[trained] X」を特訓""#),
                costume(20, 1, r#","costume3dType":"default","publishedAt":4070908800000"#),
                costume(21, 2, ""),
                costume(22, 3, r#","howToObtain":"[2021/1/1～]""#),
                costume(23, 4, ""),
                costume(24, 5, r#","archivePublishedAt":1233244800000,"publishedAt":1640995200000"#),
                costume(25, 6, r#","publishedAt":4070908800000"#),
                // Two rows of one costume.
                costume(26, 7, ""),
                costume(27, 7, ""),
            ]),
            ("resourceBoxes", format!(r#"[{{"id":1,"details":{details}}},{{"id":2}}]"#)),
            (
                "costume3dShopItems",
                format!(
                    r#"[{{"startAt":1,"bodyCostume3dId":21,"headCostume3dId":0}},{{"startAt":{Y2022},"headCostume3dId":27}}]"#
                ),
            ),
            (
                "liveMissionPeriods",
                format!(r#"[{{"id":3,"startAt":{Y2022}}}]"#),
            ),
            (
                "liveMissions",
                r#"[{"liveMissionType":"normal","liveMissionPeriodId":3,"rewards":[{"resourceBoxId":1}]},
                    {"liveMissionType":"premium","liveMissionPeriodId":3,"liveMissionRewards":[{"resourceBoxId":7}]}]"#
                    .to_string(),
            ),
        ]);

        let files = cut("jp", &tables(&rows), &[]);

        let expected = [
            (
                10,
                "source:card,cardSupply:limited,originCharacterId:2,year:2022",
            ),
            (
                11,
                "source:card,cardSupply:limited,originCharacterId:2,year:2022",
            ),
            (12, "source:card"),
            (
                13,
                "source:card,cardSupply:normal,originCharacterId:1,year:2022",
            ),
            (20, "source:initial,originCharacterId:1,year:2021"),
            (21, "source:shop,year:2021"),
            (22, "source:gacha,year:2021"),
            (23, "source:pass,year:2022"),
            (24, "source:pack,year:2022"),
            (25, "source:event,releaseAt:4070908800000"),
            (26, "source:shop,year:2022"),
            (27, "source:shop,year:2022"),
        ];
        assert_eq!(
            sources(&files[&1]),
            expected.map(|(id, source)| (id, source.to_string())).into()
        );
        assert_eq!(files[&1]["version"].as_str(), Some("7.2.0"));
        assert_eq!(
            files[&1]["costume3ds"][0]["name"].as_str(),
            Some("\"C\" 10")
        );
        assert!(sources(&files[&2]).is_empty());
    }

    #[test]
    fn a_character_file_has_the_rows_its_costumes_need() {
        let other = costume(3, 3, "").replace(r#""characterId":1"#, r#""characterId":2"#);
        let mut rows = cards().to_vec();
        rows.extend([
            costumes(&[costume(1, 1, ""), costume(2, 2, ""), other]),
            models(&[(1, "one"), (2, "two"), (3, "three")]),
            (
                "gameCharacterUnits",
                r#"[ {"id": 1, "unit": "a b"} ]"#.to_string(),
            ),
            (
                "character3ds",
                r#"[{"id":1,"characterId":2,"bodyCostume3dId":3,"headCostume3dId":2,"hairCostume3dId":3}]"#
                    .to_string(),
            ),
            (
                "costume3dModelNotAvailablePatterns",
                r#"[{"headCostume3dId":1},{"headCostume3dId":2}]"#.to_string(),
            ),
            (
                "costume3dModelDefaultHairs",
                r#"[{"headCostume3dId":3},{}]"#.to_string(),
            ),
        ]);

        let files = cut("jp", &tables(&rows), &[]);

        assert_eq!(ids(&files[&1], "costume3ds", "id"), [1, 2]);
        assert_eq!(ids(&files[&1], "costume3dModels", "costume3dId"), [1, 2]);
        assert!(files[&1]["character3ds"].as_array().unwrap().is_empty());
        // Character 2's preset wears a head of character 1.
        let two = &files[&2];
        assert_eq!(ids(two, "costume3ds", "id"), [2, 3]);
        assert_eq!(ids(two, "costume3dModels", "costume3dId"), [2, 3]);
        assert_eq!(ids(two, "character3ds", "id"), [1]);
        let heads = |table| ids(two, table, "headCostume3dId");
        assert_eq!(heads("costume3dModelNotAvailablePatterns"), [2]);
        assert_eq!(heads("costume3dModelDefaultHairs"), [3]);
        assert_eq!(two["gameCharacterUnits"][0]["unit"].as_str(), Some("a b"));
        assert!(two["gameCharacterUnit3dMotions"].is_array());
    }

    #[test]
    fn a_normalised_row_gets_its_fields_back() {
        let mut rows = cards().to_vec();
        rows.extend([
            (
                "costume3ds",
                r#"[{"id":1,"costume3dGroupId":9,"colorId":2,"partType":"body"},
                    {"id":2,"costume3dGroupId":9,"colorId":8,"characterId":2,"name":"own"}]"#
                    .to_string(),
            ),
            (
                "costume3dGroups",
                format!(
                    r#"[{{"groupId":9,"characterId":1,"name":"名 前","rarity":"rare","designer":null,"publishedAt":{Y2022},"archivePublishedAt":5,"archiveDisplayType":"none"}}]"#
                ),
            ),
            (
                "costume3dColors",
                r#"[{"id":2,"name":"red"},{"id":8,"name":null}]"#.to_string(),
            ),
        ]);

        let files = cut("tw", &tables(&rows), &[]);

        let row = sonic_rs::to_string(&files[&1]["costume3ds"][0]).unwrap();
        let restored: Value = sonic_rs::from_str(&format!(
            r#"{{"id":1,"costume3dGroupId":9,"colorId":2,"partType":"body","name":"名 前","costume3dRarity":"rare","archiveDisplayType":"none","characterId":1,"publishedAt":{Y2022},"archivePublishedAt":5,"colorName":"red"}}"#
        ))
        .unwrap();
        assert_eq!(sonic_rs::from_str::<Value>(&row).unwrap(), restored);
        let own = &files[&2]["costume3ds"][0];
        assert_eq!(own["name"].as_str(), Some("own"));
        assert!(own.get("colorName").is_none());
    }

    #[test]
    fn a_region_takes_the_origins_of_the_reference_region() {
        let shop = |id: i64, start: i64| {
            let item = format!(r#"[{{"startAt":{start},"bodyCostume3dId":{id}}}]"#);
            ("costume3dShopItems", item)
        };
        let other_character = |row: String| row.replace(r#""characterId":1"#, r#""characterId":2"#);
        let mut jp = cards().to_vec();
        jp.extend([
            costumes(&[
                costume(1, 1, ""),
                costume(2, 2, ""),
                costume(3, 3, ""),
                other_character(costume(4, 4, "")),
                costume(6, 6, ""),
                costume(7, 7, ""),
            ]),
            models(&[(1, "a"), (2, "b"), (3, "b"), (4, "a"), (7, "d"), (7, "e")]),
            shop(1, Y2022),
        ]);
        let mut tw = cards().to_vec();
        tw.extend([
            costumes(&[
                // jp's costume 1 under another number: not character 2's.
                costume(100, 1, &format!(r#","publishedAt":{Y2099}"#)),
                costume(101, 2, ""),
                // No model: the same number, part and colour.
                costume(6, 6, ""),
                costume(1, 7, "").replace(r#""colorId":1"#, r#""colorId":3"#),
                // Only one of its models is in jp.
                costume(102, 8, ""),
                costume(103, 9, ""),
            ]),
            models(&[
                (100, "a"),
                (101, "b"),
                (102, "d"),
                (102, "new"),
                (103, "tw_only"),
                (999, "unknown"),
                (1, ""),
            ]),
            shop(103, NOW),
        ]);
        let mut cn = cards().to_vec();
        cn.extend([costumes(&[costume(5, 5, "")]), models(&[(5, "tw_only")])]);
        let (jp, tw, cn) = (tables(&jp), tables(&tw), tables(&cn));

        let files = cut("tw", &tw, &[("jp", &jp), ("cn", &cn)]);

        let expected = [
            (1, "source:other,regions:[tw]"),
            (6, "source:other"),
            (100, "source:shop,year:2022,releaseAt:4070908800000"),
            (101, "source:other"),
            (102, "source:other"),
            (103, "source:shop,year:2024,regions:[tw,cn]"),
        ];
        assert_eq!(
            sources(&files[&1]),
            expected.map(|(id, source)| (id, source.to_string())).into()
        );
    }

    #[test]
    fn a_broken_table_is_named() {
        let mut rows = cards().to_vec();
        rows.push(("costume3ds", r#"[{"id":"x"}]"#.to_string()));
        let error = RegionCostumes::read("jp", &tables(&rows)).err().unwrap();
        assert!(error.to_string().contains("`costume3ds`"), "{error}");
    }

    #[test]
    fn a_region_depends_on_the_tables_it_is_compared_with() {
        assert!(depends_on("jp", "jp", "character3ds"));
        assert!(!depends_on("jp", "tw", "costume3ds"));
        assert!(depends_on("tw", "jp", "cards"));
        assert!(depends_on("tw", "cn", "costume3dGroups"));
        assert!(!depends_on("tw", "cn", "cards"));
        assert!(!depends_on("tw", "jp", "character3ds"));
        let (required, optional): (Vec<_>, Vec<_>) = super::tables().partition(|(_, must)| *must);
        assert_eq!((required.len(), optional.len()), (15, 3));
    }
}
