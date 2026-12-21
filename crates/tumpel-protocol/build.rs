use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

use proc_macro2::{Group, TokenStream, TokenTree};
use progenitor_impl::{GenerationSettings, Generator, TypeImpl};
use quote::{format_ident, quote};
use schemars::schema::{InstanceType, SchemaObject};

const CURRENT: &str = "openapi";
const FROZEN: [u16; 4] = [43, 48, 55, 56];
const FROZEN_ROOT: &str = "Channel";

fn settings() -> GenerationSettings {
    let mut settings = GenerationSettings::default();
    settings.with_conversion(
        SchemaObject {
            instance_type: Some(InstanceType::String.into()),
            format: Some("date-time".to_string()),
            ..SchemaObject::default()
        },
        "::chrono::DateTime<::chrono::FixedOffset>",
        [TypeImpl::Display, TypeImpl::FromStr].into_iter(),
    );
    settings.with_derive("PartialEq");
    settings
}

fn screaming(name: &str) -> String {
    let mut screamed = String::new();
    for (index, letter) in name.chars().enumerate() {
        if index > 0 && letter.is_ascii_uppercase() {
            screamed.push('_');
        }
        screamed.push(letter.to_ascii_uppercase());
    }
    screamed
}

type NamedValues = (Vec<String>, Vec<i64>);

fn bound_values(name: &str, schema: &openapiv3::Schema) -> Result<Option<NamedValues>, String> {
    let Some(names) = schema.schema_data.extensions.get("x-bound-names") else {
        return Ok(None);
    };
    let openapiv3::SchemaKind::Type(openapiv3::Type::Integer(integer)) = &schema.schema_kind else {
        return Err(format!(
            "{name} carries x-bound-names but is no integer. Fix: its scalar in typespec/lib."
        ));
    };
    let names: Vec<String> = serde_json::from_value(names.clone())
        .map_err(|e| format!("{name} x-bound-names is not a list of names: {e}."))?;
    let (Some(minimum), Some(maximum)) = (integer.minimum, integer.maximum) else {
        return Err(format!(
            "{name} carries x-bound-names without both bounds. Fix: give it @minValue and @maxValue."
        ));
    };
    Ok(Some((names, vec![minimum, maximum])))
}

fn named_values(name: &str, schema: &openapiv3::Schema) -> Result<Option<NamedValues>, String> {
    let Some(names) = schema.schema_data.extensions.get("x-enum-varnames") else {
        return bound_values(name, schema);
    };
    let openapiv3::SchemaKind::Type(openapiv3::Type::Integer(integer)) = &schema.schema_kind else {
        return Err(format!(
            "{name} carries x-enum-varnames but is no integer enum. Fix: typespec/npm-scripts/enum-names.mjs."
        ));
    };
    let names: Vec<String> = serde_json::from_value(names.clone())
        .map_err(|e| format!("{name} x-enum-varnames is not a list of names: {e}."))?;
    let values: Vec<i64> = integer
        .enumeration
        .iter()
        .copied()
        .collect::<Option<_>>()
        .ok_or_else(|| format!("{name} lists a null enum value."))?;
    Ok(Some((names, values)))
}

fn rust_name(name: &str) -> String {
    name.replace(|letter: char| !letter.is_ascii_alphanumeric(), "")
}

fn enum_constants(spec: &openapiv3::OpenAPI) -> Result<TokenStream, String> {
    let mut tokens = TokenStream::new();
    let Some(components) = &spec.components else {
        return Ok(tokens);
    };
    for (name, schema) in &components.schemas {
        let openapiv3::ReferenceOr::Item(schema) = schema else {
            continue;
        };
        let Some((names, values)) = named_values(name, schema)? else {
            continue;
        };
        if names.len() != values.len() {
            return Err(format!(
                "{name} names {} of its {} enum values.",
                names.len(),
                values.len()
            ));
        }
        let width = if values.iter().all(|value| u16::try_from(*value).is_ok()) {
            quote!(u16)
        } else {
            quote!(i64)
        };
        let type_name = format_ident!("{}", rust_name(name));
        let constants = names.iter().zip(&values).map(|(member, value)| {
            let constant = format_ident!("{}", screaming(member));
            let literal = proc_macro2::Literal::i64_unsuffixed(*value);
            quote! { pub const #constant: #width = #literal; }
        });
        tokens.extend(quote! { impl types::#type_name { #(#constants)* } });
    }
    Ok(tokens)
}

fn implements(implemented: &syn::ItemImpl, type_name: &str, trait_name: &str) -> bool {
    let self_named = matches!(&*implemented.self_ty, syn::Type::Path(path) if path.path.is_ident(type_name));
    let trait_named = implemented
        .trait_
        .as_ref()
        .and_then(|(path, _)| path.segments.last())
        .is_some_and(|segment| segment.ident == trait_name);
    self_named && trait_named
}

fn without_derive(attribute: &mut syn::Attribute, name: &str) -> Result<(), String> {
    if !attribute.path().is_ident("derive") {
        return Ok(());
    }
    let derived = attribute
        .parse_args_with(syn::punctuated::Punctuated::<syn::Path, syn::Token![,]>::parse_terminated)
        .map_err(|e| format!("progenitor emitted a derive list syn cannot read: {e}."))?;
    let kept = derived
        .into_iter()
        .filter(|path| path.segments.last().is_none_or(|segment| segment.ident != name));
    *attribute = syn::parse_quote!(#[derive(#(#kept),*)]);
    Ok(())
}

fn display_unrecognised(implemented: &mut syn::ItemImpl) -> bool {
    let Some(syn::ImplItem::Fn(fmt)) = implemented.items.first_mut() else {
        return false;
    };
    let Some(syn::Stmt::Expr(syn::Expr::Match(matched), _)) = fmt.block.stmts.last_mut() else {
        return false;
    };
    matched
        .arms
        .push(syn::parse_quote!(Self::Unrecognised(ref code) => f.write_str(code)));
    true
}

fn open_enum(items: &mut [syn::Item], name: &str) -> Result<(), String> {
    let mut opened = false;
    let mut displayed = false;
    let mut union = false;
    for item in items {
        match item {
            syn::Item::Enum(declared) if declared.ident == name => {
                for attribute in &mut declared.attrs {
                    without_derive(attribute, "Copy")?;
                }
                union = declared
                    .variants
                    .iter()
                    .any(|variant| !matches!(variant.fields, syn::Fields::Unit));
                let fallback = if union {
                    syn::parse_quote!(Unrecognised(::serde_json::Value))
                } else {
                    syn::parse_quote!(
                        #[serde(untagged)]
                        Unrecognised(::std::string::String)
                    )
                };
                declared.variants.push(fallback);
                opened = true;
            }
            syn::Item::Impl(implemented) if implements(implemented, name, "Display") => {
                displayed = display_unrecognised(implemented);
            }
            _ => {}
        }
    }
    if opened && (displayed || union) {
        return Ok(());
    }
    Err(format!(
        "progenitor emitted no enum {name} with a Display match to open. Fix: update the enum opening pass."
    ))
}

fn types_module(file: &mut syn::File) -> Result<&mut Vec<syn::Item>, String> {
    file.items
        .iter_mut()
        .find_map(|item| match item {
            syn::Item::Mod(module) if module.ident == "types" => module.content.as_mut().map(|(_, items)| items),
            _ => None,
        })
        .ok_or_else(|| "progenitor emitted no types module.".to_string())
}

fn open_enums(file: &mut syn::File) -> Result<(), String> {
    let types = types_module(file)?;
    let names: Vec<String> = types
        .iter()
        .filter_map(|item| match item {
            syn::Item::Enum(declared) => Some(declared.ident.to_string()),
            _ => None,
        })
        .collect();
    names.iter().try_for_each(|name| open_enum(types, name))
}

fn variant_payload(variant: &syn::Variant) -> Option<(&syn::Ident, &syn::Type, &syn::Ident)> {
    let syn::Fields::Unnamed(fields) = &variant.fields else {
        return None;
    };
    let field = fields.unnamed.first()?;
    let syn::Type::Path(payload) = &field.ty else {
        return None;
    };
    Some((&variant.ident, &field.ty, &payload.path.segments.last()?.ident))
}

fn literal_property<'a>(schema: &'a openapiv3::Schema, property: &str) -> Option<&'a str> {
    let openapiv3::SchemaKind::Type(openapiv3::Type::Object(object)) = &schema.schema_kind else {
        return None;
    };
    let openapiv3::ReferenceOr::Item(kind) = object.properties.get(property)? else {
        return None;
    };
    let openapiv3::SchemaKind::Type(openapiv3::Type::String(string)) = &kind.schema_kind else {
        return None;
    };
    let [Some(value)] = string.enumeration.as_slice() else {
        return None;
    };
    Some(value)
}

type KindMapping = (String, Option<String>, syn::Ident, syn::Type);
type KindVariant = (Option<String>, syn::Ident, syn::Type);

fn inferred_kind_mapping(declared: &syn::ItemEnum, components: &openapiv3::Components) -> Option<Vec<KindMapping>> {
    let mut mappings = Vec::new();
    for variant in declared
        .variants
        .iter()
        .filter(|variant| variant.ident != "Unrecognised")
    {
        let (member, payload, payload_name) = variant_payload(variant)?;
        let schema = components.schemas.iter().find_map(|(component, schema)| {
            if payload_name != &rust_name(component) {
                return None;
            }
            match schema {
                openapiv3::ReferenceOr::Item(schema) => Some(schema),
                openapiv3::ReferenceOr::Reference { .. } => None,
            }
        })?;
        mappings.push((
            literal_property(schema, "kind")?.to_string(),
            literal_property(schema, "state").map(str::to_string),
            member.clone(),
            payload.clone(),
        ));
    }
    (!mappings.is_empty()).then_some(mappings)
}

fn decoding_arms(mappings: Vec<KindMapping>) -> Result<Vec<TokenStream>, String> {
    let mut groups: Vec<(String, Vec<KindVariant>)> = Vec::new();
    for (value, state, member, payload) in mappings {
        if let Some((_, variants)) = groups.iter_mut().find(|(known, _)| known == &value) {
            variants.push((state, member, payload));
            continue;
        }
        groups.push((value, vec![(state, member, payload)]));
    }
    groups
        .into_iter()
        .map(|(value, variants)| {
            let states = variants
                .iter()
                .map(|(state, _, _)| state.clone())
                .collect::<Option<Vec<_>>>();
            let unique_states = variants.len() > 1
                && states.as_ref().is_some_and(|states| {
                    let mut unique = std::collections::BTreeSet::new();
                    states.iter().all(|state| unique.insert(state))
                });
            let body = if unique_states {
                let mut arms = Vec::new();
                for (state, member, payload) in variants {
                    let state = state.ok_or_else(|| "a literal-state group lost its state.".to_string())?;
                    arms.push(quote! {
                        Some(#state) => Self::#member(
                            ::serde_json::from_value::<#payload>(value.clone())
                                .map_err(::serde::de::Error::custom)?
                        )
                    });
                }
                quote! {
                    match value.get("state").and_then(::serde_json::Value::as_str) {
                        #(#arms,)*
                        _ => Self::Unrecognised(value),
                    }
                }
            } else {
                let (last, earlier) = variants
                    .split_last()
                    .ok_or_else(|| "a discriminator group contains no variants.".to_string())?;
                let (_, last_member, last_payload) = last;
                earlier.iter().rev().fold(
                    quote! {
                        Self::#last_member(
                            ::serde_json::from_value::<#last_payload>(value.clone())
                                .map_err(::serde::de::Error::custom)?
                        )
                    },
                    |fallback, (_, member, payload)| {
                        quote! {
                            match ::serde_json::from_value::<#payload>(value.clone()) {
                                Ok(parsed) => Self::#member(parsed),
                                Err(_) => #fallback,
                            }
                        }
                    },
                )
            };
            Ok(quote! { Some(#value) => { #body } })
        })
        .collect()
}

fn discriminate_enums(file: &mut syn::File, spec: &openapiv3::OpenAPI) -> Result<(), String> {
    let Some(components) = &spec.components else {
        return Ok(());
    };
    let types = types_module(file)?;
    let mut implementations = Vec::new();
    for item in types.iter_mut() {
        let syn::Item::Enum(declared) = item else {
            continue;
        };
        let name = &declared.ident;
        let schema = components
            .schemas
            .iter()
            .find(|(component, _)| name == &rust_name(component))
            .and_then(|(_, schema)| match schema {
                openapiv3::ReferenceOr::Item(schema) => Some(schema),
                openapiv3::ReferenceOr::Reference { .. } => None,
            });
        let (tag, mappings) =
            if let Some(discriminator) = schema.and_then(|schema| schema.schema_data.discriminator.as_ref()) {
                let mut mappings = Vec::new();
                for variant in &declared.variants {
                    let Some((member, payload, payload_name)) = variant_payload(variant) else {
                        continue;
                    };
                    for (value, target) in &discriminator.mapping {
                        if target
                            .rsplit('/')
                            .next()
                            .is_none_or(|component| payload_name != &rust_name(component))
                        {
                            continue;
                        }
                        mappings.push((value.clone(), None, member.clone(), payload.clone()));
                    }
                }
                (discriminator.property_name.clone(), mappings)
            } else {
                let Some(mappings) = inferred_kind_mapping(declared, components) else {
                    continue;
                };
                ("kind".to_string(), mappings)
            };
        if mappings.is_empty() {
            return Err(format!(
                "{name} has a discriminator but no generated variants match it."
            ));
        }
        let arms = decoding_arms(mappings)?;
        for attribute in &mut declared.attrs {
            without_derive(attribute, "Deserialize")?;
        }
        implementations.push(syn::parse_quote! {
            impl<'de> ::serde::Deserialize<'de> for #name {
                fn deserialize<D>(deserializer: D) -> ::std::result::Result<Self, D::Error>
                where D: ::serde::Deserializer<'de> {
                    let value = <::serde_json::Value as ::serde::Deserialize>::deserialize(deserializer)?;
                    Ok(match value.get(#tag).and_then(::serde_json::Value::as_str) {
                        #(#arms,)*
                        _ => Self::Unrecognised(value),
                    })
                }
            }
        });
    }
    types.extend(implementations);
    Ok(())
}

const PATH_NEWTYPES: [&str; 1] = ["PathText"];
const REFUSALS: [&str; 3] = ["longer than", "shorter than", "doesn't match pattern"];

fn string_newtype(item: &syn::Item) -> Option<syn::Ident> {
    let syn::Item::Struct(declared) = item else {
        return None;
    };
    let syn::Fields::Unnamed(fields) = &declared.fields else {
        return None;
    };
    let mut fields = fields.unnamed.iter();
    let (Some(field), None) = (fields.next(), fields.next()) else {
        return None;
    };
    let field_type = &field.ty;
    let string = quote!(::std::string::String).to_string();
    (quote!(#field_type).to_string() == string).then(|| declared.ident.clone())
}

fn named_refusals(tokens: TokenStream, name: &str) -> TokenStream {
    tokens
        .into_iter()
        .map(|tree| match tree {
            TokenTree::Group(group) => {
                let mut named = Group::new(group.delimiter(), named_refusals(group.stream(), name));
                named.set_span(group.span());
                TokenTree::Group(named)
            }
            TokenTree::Literal(literal) => match syn::parse_str::<syn::LitStr>(&literal.to_string()) {
                Ok(text) if REFUSALS.iter().any(|refusal| text.value().starts_with(refusal)) => {
                    TokenTree::Literal(proc_macro2::Literal::string(&format!("{name}: {}", text.value())))
                }
                _ => TokenTree::Literal(literal),
            },
            other => other,
        })
        .collect()
}

fn string_access(name: &syn::Ident) -> Vec<syn::Item> {
    let mut items: Vec<syn::Item> = vec![
        syn::parse_quote! {
            impl #name {
                pub fn as_str(&self) -> &str {
                    &self.0
                }
            }
        },
        syn::parse_quote! {
            impl ::std::convert::AsRef<str> for #name {
                fn as_ref(&self) -> &str {
                    &self.0
                }
            }
        },
        syn::parse_quote! {
            impl ::std::fmt::Display for #name {
                fn fmt(&self, f: &mut ::std::fmt::Formatter<'_>) -> ::std::fmt::Result {
                    f.write_str(&self.0)
                }
            }
        },
    ];
    items.push(syn::parse_quote! {
        impl ::std::convert::AsRef<::std::ffi::OsStr> for #name {
            fn as_ref(&self) -> &::std::ffi::OsStr {
                self.0.as_ref()
            }
        }
    });
    if PATH_NEWTYPES.iter().any(|path| name == path) {
        items.push(syn::parse_quote! {
            impl ::std::convert::AsRef<::std::path::Path> for #name {
                fn as_ref(&self) -> &::std::path::Path {
                    self.0.as_ref()
                }
            }
        });
    }
    items
}

fn string_newtypes(types: &mut Vec<syn::Item>) -> Result<(), String> {
    let names: Vec<syn::Ident> = types.iter().filter_map(string_newtype).collect();
    let newtype_of = |implemented: &syn::ItemImpl| {
        names
            .iter()
            .find(|name| matches!(&*implemented.self_ty, syn::Type::Path(path) if path.path.is_ident(*name)))
            .cloned()
    };
    let mut kept = Vec::with_capacity(types.len());
    for item in types.drain(..) {
        let syn::Item::Impl(implemented) = &item else {
            kept.push(item);
            continue;
        };
        let Some(name) = newtype_of(implemented) else {
            kept.push(item);
            continue;
        };
        let name = name.to_string();
        if implements(implemented, &name, "FromStr") {
            let renamed = named_refusals(quote!(#implemented), &name);
            kept.push(syn::parse2(renamed).map_err(|e| format!("renaming the {name} refusals: {e}."))?);
            continue;
        }
        kept.push(item);
    }
    for name in &names {
        let at = kept
            .iter()
            .position(|item| string_newtype(item).as_ref() == Some(name))
            .ok_or_else(|| format!("the {name} newtype went missing while adding its string access."))?;
        kept.splice((at + 1)..=at, string_access(name));
    }
    *types = kept;
    Ok(())
}

fn types_only(mut file: syn::File) -> Result<syn::File, String> {
    file.items.retain(|item| match item {
        syn::Item::Mod(module) => module.ident == "types",
        syn::Item::Impl(implemented) => {
            matches!(&*implemented.self_ty, syn::Type::Path(path) if path.path.segments.first().is_some_and(|segment| segment.ident == "types"))
        }
        _ => false,
    });
    let types = types_module(&mut file)?;
    string_newtypes(types)?;
    Ok(file)
}

fn references(value: &serde_json::Value, found: &mut Vec<String>) {
    match value {
        serde_json::Value::Object(object) => {
            if let Some(serde_json::Value::String(target)) = object.get("$ref") {
                found.extend(target.strip_prefix("#/components/schemas/").map(str::to_string));
            }
            object.values().for_each(|nested| references(nested, found));
        }
        serde_json::Value::Array(items) => items.iter().for_each(|nested| references(nested, found)),
        _ => {}
    }
}

fn reachable(schemas: &serde_json::Map<String, serde_json::Value>, root: &str) -> BTreeSet<String> {
    let mut kept = BTreeSet::new();
    let mut waiting: Vec<String> = schemas.keys().filter(|name| name.starts_with(root)).cloned().collect();
    while let Some(name) = waiting.pop() {
        if !kept.insert(name.clone()) {
            continue;
        }
        let mut found = Vec::new();
        if let Some(schema) = schemas.get(&name) {
            references(schema, &mut found);
        }
        waiting.extend(found.into_iter().filter(|name| !kept.contains(name)));
    }
    kept
}

fn read_spec(package: &str, root: Option<&str>) -> Result<openapiv3::OpenAPI, String> {
    let manifest = PathBuf::from(std::env::var_os("CARGO_MANIFEST_DIR").ok_or("cargo set no CARGO_MANIFEST_DIR")?);
    let input = manifest
        .join("../../node_modules/@tumpel")
        .join(package)
        .join("openapi.json");
    println!("cargo::rerun-if-changed={}", input.display());
    let text = fs::read_to_string(&input).map_err(|e| {
        format!(
            "reading {}: {e}. Fix: run 'just install' to fetch the pinned tumpel/protocol release.",
            input.display()
        )
    })?;
    let parsed: serde_json::Value =
        serde_json::from_str(&text).map_err(|e| format!("parsing {}: {e}.", input.display()))?;
    let Some(root) = root else {
        return serde_json::from_value(parsed)
            .map_err(|e| format!("{} does not hold OpenAPI 3.0: {e}.", input.display()));
    };
    let mut schemas = parsed
        .pointer("/components/schemas")
        .and_then(serde_json::Value::as_object)
        .cloned()
        .ok_or_else(|| format!("{} holds no components.schemas object.", input.display()))?;
    let kept = reachable(&schemas, root);
    schemas.retain(|name, _| kept.contains(name));
    serde_json::from_value(serde_json::json!({
        "openapi": "3.0.0",
        "info": { "title": package, "version": "0" },
        "paths": {},
        "components": { "schemas": schemas },
    }))
    .map_err(|e| format!("{} does not hold OpenAPI 3.0 schemas: {e}.", input.display()))
}

fn generate_file(spec: &openapiv3::OpenAPI) -> Result<syn::File, String> {
    let mut tokens = Generator::new(&settings())
        .generate_tokens(spec)
        .map_err(|e| format!("progenitor rejected openapi.json: {e}. Fix: adjust the TypeSpec in tumpel/protocol."))?;
    tokens.extend(enum_constants(spec)?);
    let mut file = syn::parse2(tokens).map_err(|e| format!("progenitor emitted invalid Rust: {e}."))?;
    open_enums(&mut file)?;
    discriminate_enums(&mut file, spec)?;
    Ok(file)
}

fn write_types(out: &Path, name: &str, package: &str, root: Option<&str>) -> Result<(), String> {
    let mut file = generate_file(&read_spec(package, root)?)?;
    if root.is_some() {
        file = types_only(file)?;
    } else {
        string_newtypes(types_module(&mut file)?)?;
    }
    let output = out.join(format!("{name}.rs"));
    fs::write(&output, quote!(#file).to_string()).map_err(|e| format!("writing {}: {e}.", output.display()))
}

fn main() -> Result<(), String> {
    let out = PathBuf::from(std::env::var_os("OUT_DIR").ok_or("cargo set no OUT_DIR")?);
    write_types(&out, "types", CURRENT, None)?;
    for version in FROZEN {
        write_types(
            &out,
            &format!("v{version}"),
            &format!("{CURRENT}-channel-{version}"),
            Some(FROZEN_ROOT),
        )?;
    }
    Ok(())
}
