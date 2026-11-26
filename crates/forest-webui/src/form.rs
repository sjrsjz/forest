//! Configuration widgets derived from declared types, independent of any plugin.
use forest_protocol::{Schema, Value};
use forest_serde::adt::{SchemaEnum, VariantPayloadSchema, VariantPayloadValue};
use forest_serde::symbol::{NONE_TAG, SOME_TAG};
use serde::Serialize;
use std::collections::BTreeSet;

#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum Form {
    String {
        value: String,
    },
    Bool {
        value: bool,
    },
    Integer {
        value: String,
        bits: u8,
    },
    Record {
        fields: Vec<Field>,
    },
    Tuple {
        items: Vec<Form>,
    },
    List {
        items: Vec<Form>,
        template: Box<Form>,
    },
    Map {
        entries: Vec<MapEntry>,
        template: Box<MapEntry>,
    },
    Optional {
        enabled: bool,
        inner: Box<Form>,
    },
    Variant {
        selected: String,
        cases: Vec<Case>,
    },
    Text {
        value: String,
    },
}
#[derive(Serialize)]
pub(crate) struct Field {
    name: String,
    control: Form,
}
#[derive(Serialize)]
pub(crate) struct Case {
    name: String,
    payload: Form,
}

#[derive(Serialize)]
pub(crate) struct MapEntry {
    key: Form,
    value: Form,
}

pub(crate) fn project(schema: &Schema, value: &Value) -> Form {
    control(schema, schema.root(), value)
}

fn resolve<'a>(schema: &'a Schema, mut node: &'a SchemaEnum) -> Option<&'a SchemaEnum> {
    let mut visited = BTreeSet::new();
    while let SchemaEnum::Ref(index) = node {
        if !visited.insert(*index) {
            return None;
        }
        node = &schema.schemas()[*index];
    }
    Some(node)
}

// New optional values and unselected enum payloads need an initial widget value.
fn initial(schema: &Schema, node: &SchemaEnum) -> Option<Value> {
    initial_value(schema, node, &mut BTreeSet::new())
}

fn initial_value(
    schema: &Schema,
    node: &SchemaEnum,
    visiting: &mut BTreeSet<usize>,
) -> Option<Value> {
    if let SchemaEnum::Ref(index) = node {
        if !visiting.insert(*index) {
            return None;
        }
        let value = initial_value(schema, &schema.schemas()[*index], visiting);
        visiting.remove(index);
        return value;
    }
    if let Some(inner) = node.optional_inner() {
        initial_value(schema, inner, visiting)?;
        return Some(Value::none());
    }
    Some(match node {
        SchemaEnum::String => Value::String(String::new()),
        SchemaEnum::Bool => Value::Bool(false),
        SchemaEnum::I32 => Value::I32(0),
        SchemaEnum::I64 => Value::I64(0),
        SchemaEnum::Record(fields) => Value::Record(
            fields
                .iter()
                .map(|(name, node)| Some((name.clone(), initial_value(schema, node, visiting)?)))
                .collect::<Option<_>>()?,
        ),
        SchemaEnum::Variant(cases) => {
            // The selector will render a template for every payload.
            for payload in cases.values() {
                match payload {
                    VariantPayloadSchema::Unnamed(items) => {
                        for item in items {
                            initial_value(schema, item, visiting)?;
                        }
                    }
                    VariantPayloadSchema::Named(fields) => {
                        for item in fields.values() {
                            initial_value(schema, item, visiting)?;
                        }
                    }
                }
            }
            let (name, _) = cases.iter().find(|(_, payload)| {
                matches!(payload, VariantPayloadSchema::Unnamed(items) if items.is_empty())
            })?;
            Value::Variant(name.clone(), VariantPayloadValue::Unnamed(vec![]))
        }
        _ => return None,
    })
}

fn enum_case(
    schema: &Schema,
    node: &VariantPayloadSchema,
    current: Option<&VariantPayloadValue>,
) -> Option<Form> {
    match (node, current) {
        (VariantPayloadSchema::Unnamed(nodes), current) => {
            let values = match current {
                Some(VariantPayloadValue::Unnamed(values)) => values.clone(),
                None => nodes
                    .iter()
                    .map(|n| initial(schema, n))
                    .collect::<Option<Vec<_>>>()?,
                _ => return None,
            };
            Some(control(
                schema,
                &SchemaEnum::Tuple(nodes.clone()),
                &Value::Tuple(values),
            ))
        }
        (VariantPayloadSchema::Named(nodes), current) => {
            let values = match current {
                Some(VariantPayloadValue::Named(values)) => values.clone(),
                None => nodes
                    .iter()
                    .map(|(name, n)| Some((name.clone(), initial(schema, n)?)))
                    .collect::<Option<_>>()?,
                _ => return None,
            };
            Some(control(
                schema,
                &SchemaEnum::Record(nodes.clone()),
                &Value::Record(values),
            ))
        }
    }
}

fn control(schema: &Schema, node: &SchemaEnum, value: &Value) -> Form {
    let node = resolve(schema, node);
    if let Some(inner) = node.and_then(SchemaEnum::optional_inner) {
        return match value {
            Value::Variant(tag, VariantPayloadValue::Unnamed(items))
                if tag.as_str() == SOME_TAG && items.len() == 1 =>
            {
                Form::Optional {
                    enabled: true,
                    inner: Box::new(control(schema, inner, &items[0])),
                }
            }
            Value::Variant(tag, _) if tag.as_str() == NONE_TAG => match initial(schema, inner) {
                Some(value) => Form::Optional {
                    enabled: false,
                    inner: Box::new(control(schema, inner, &value)),
                },
                None => text(value),
            },
            _ => text(value),
        };
    }
    match (node, value) {
        (Some(SchemaEnum::String), Value::String(value)) => Form::String {
            value: value.clone(),
        },
        (Some(SchemaEnum::Bool), Value::Bool(value)) => Form::Bool { value: *value },
        (Some(SchemaEnum::I32), Value::I32(value)) => Form::Integer {
            value: value.to_string(),
            bits: 32,
        },
        (Some(SchemaEnum::I64), Value::I32(value)) => Form::Integer {
            value: value.to_string(),
            bits: 32,
        },
        (Some(SchemaEnum::I64), Value::I64(value)) => Form::Integer {
            value: value.to_string(),
            bits: 64,
        },
        (Some(SchemaEnum::Record(nodes)), Value::Record(values)) => Form::Record {
            fields: values
                .iter()
                .map(|(name, value)| Field {
                    name: name.to_string(),
                    control: nodes
                        .get(name)
                        .map(|n| control(schema, n, value))
                        .unwrap_or_else(|| text(value)),
                })
                .collect(),
        },
        (Some(SchemaEnum::Tuple(nodes)), Value::Tuple(values)) => Form::Tuple {
            items: values
                .iter()
                .enumerate()
                .map(|(index, value)| {
                    nodes
                        .get(index)
                        .map(|n| control(schema, n, value))
                        .unwrap_or_else(|| text(value))
                })
                .collect(),
        },
        (Some(SchemaEnum::Array(inner)), Value::Array(values)) => match initial(schema, inner) {
            Some(value) => Form::List {
                items: values
                    .iter()
                    .map(|value| control(schema, inner, value))
                    .collect(),
                template: Box::new(control(schema, inner, &value)),
            },
            None => text(value),
        },
        (Some(SchemaEnum::Map(key, item)), Value::Map(entries))
            if matches!(
                resolve(schema, key),
                Some(SchemaEnum::String | SchemaEnum::I32 | SchemaEnum::I64)
            ) =>
        {
            match (initial(schema, key), initial(schema, item)) {
                (Some(initial_key), Some(initial_value)) => Form::Map {
                    entries: entries
                        .iter()
                        .map(|(k, v)| MapEntry {
                            key: control(schema, key, k),
                            value: control(schema, item, v),
                        })
                        .collect(),
                    template: Box::new(MapEntry {
                        key: control(schema, key, &initial_key),
                        value: control(schema, item, &initial_value),
                    }),
                },
                _ => text(value),
            }
        }
        (Some(SchemaEnum::Variant(nodes)), Value::Variant(selected, payload)) => {
            let cases = nodes
                .iter()
                .map(|(name, node)| {
                    Some(Case {
                        name: name.to_string(),
                        payload: enum_case(schema, node, (name == selected).then_some(payload))?,
                    })
                })
                .collect::<Option<Vec<_>>>();
            match cases {
                Some(cases) => Form::Variant {
                    selected: selected.to_string(),
                    cases,
                },
                None => text(value),
            }
        }
        _ => text(value),
    }
}

fn text(value: &Value) -> Form {
    Form::Text {
        value: value.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use forest_protocol::{AsSchema, AsValue};
    use forest_serde::{DeriveSchema, DeriveValue};

    #[derive(DeriveSchema, DeriveValue)]
    enum Selection {
        Default,
        Count(i64),
    }
    #[derive(DeriveSchema, DeriveValue)]
    struct GroupOverride {
        group_id: i64,
        enabled: bool,
    }
    #[derive(DeriveSchema, DeriveValue)]
    struct Profile {
        model: Option<String>,
        output_limit: Option<Selection>,
    }
    #[derive(DeriveSchema, DeriveValue)]
    struct Example {
        label: String,
        enabled: bool,
        count: i64,
        items: Vec<i64>,
        groups: Vec<GroupOverride>,
        profiles: std::collections::BTreeMap<i64, Profile>,
        note: Option<String>,
        selection: Selection,
    }

    #[test]
    fn forms_keep_integer_precision_enum_payloads_and_extra_fields() {
        let mut value = Example {
            label: "a\n\"b".into(),
            enabled: true,
            count: i64::MAX,
            items: vec![i64::MAX],
            groups: vec![],
            profiles: Default::default(),
            note: None,
            selection: Selection::Count(16384),
        }
        .as_value();
        let Value::Record(values) = &mut value else {
            unreachable!()
        };
        let extra = Value::Bytes(vec![0, 255]);
        let extra_text = extra.to_string();
        values.insert("extra".into(), extra);
        let json = serde_json::to_value(project(&Example::as_schema(), &value)).unwrap();
        let fields = json["fields"].as_array().unwrap();
        let field = |name: &str| &fields.iter().find(|f| f["name"] == name).unwrap()["control"];
        assert_eq!(field("count")["value"], i64::MAX.to_string());
        assert_eq!(field("items")["kind"], "list");
        assert_eq!(field("items")["items"][0]["value"], i64::MAX.to_string());
        assert_eq!(field("items")["template"]["bits"], 64);
        assert_eq!(field("groups")["kind"], "list");
        assert_eq!(field("groups")["template"]["kind"], "record");
        assert_eq!(
            field("groups")["template"]["fields"][0]["control"]["kind"],
            "bool"
        );
        assert_eq!(
            field("groups")["template"]["fields"][1]["control"]["bits"],
            64
        );
        assert_eq!(field("note")["enabled"], false);
        assert_eq!(field("note")["inner"]["kind"], "string");
        let map = field("profiles");
        assert_eq!(map["kind"], "map");
        assert_eq!(map["entries"].as_array().unwrap().len(), 0);
        assert_eq!(map["template"]["key"]["bits"], 64);
        let profile = map["template"]["value"]["fields"].as_array().unwrap();
        assert_eq!(profile[0]["name"], "model");
        assert_eq!(profile[0]["control"]["enabled"], false);
        assert_eq!(profile[1]["control"]["inner"]["selected"], "Default");
        let selection = field("selection");
        assert_eq!(selection["selected"], "Count");
        let count = selection["cases"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["name"] == "Count")
            .unwrap();
        assert_eq!(count["payload"]["items"][0]["value"], "16384");
        assert_eq!(count["payload"]["items"][0]["bits"], 64);
        assert_eq!(field("extra")["value"], extra_text);
    }

    #[test]
    fn recursive_optional_keeps_its_original_text() {
        let schema = Schema::from_schemas(vec![SchemaEnum::optional(SchemaEnum::Ref(0))]).unwrap();
        assert!(matches!(project(&schema,&Value::none()),Form::Text { value } if value == "null"));
    }
}
