//! `#[derive(Action)]`, `#[derive(Effect)]`, `#[derive(Event)]` and
//! `#[derive(Output)]`: each implements `Message` (`TYPE`, `kind()`, logging)
//! and the category's marker trait.
//!
//! ```text
//! #[derive(Debug, Action)]
//! #[causet(type = "downloader.action")]          // required: the type's name
//! enum DownloaderAction {
//!     Fetch(String),                             // kind "downloader.fetch"
//!     #[causet(kind = "downloader.got")]
//!     Completed { bytes: usize },                // kind overridden
//!     #[causet(nested)]
//!     Retry(RetryAction),                        // kind delegated to the inner message
//! }
//! ```
//!
//! Type-level options: `type` (required), `prefix` (the kinds' prefix; default
//! `type` without its last `.` segment), `kind` (a struct's kind; default
//! `type`), `crate` (the path to causet; default `::causet`), `log`. Variant
//! options: `kind`, `nested` (a variant with one unnamed field holding a
//! message), `log`.
//!
//! `log(level = "warn", fields(peer, n = count, display(addr)))` chooses what
//! logging records at start: the level (`trace` to `error`; default `debug`,
//! or the type's level for its variants) and named fields, by `Debug` unless
//! written `display(...)`. An enum's fields are logged by each variant that
//! has them, unless it lists its own (`fields()` for none). A `nested` variant
//! delegates both to the inner message.
//!
//! A log field's value may be any expression over the message's fields, each
//! in scope as a reference: `fields(seq = frame.seq_no, count = items.len(),
//! tip = display(block.hash()))`. It needs a name, and is evaluated only when
//! an observer reads the fields.

use proc_macro::TokenStream;
use proc_macro2::{Span, TokenStream as Tokens};
use quote::{ToTokens, quote};
use syn::meta::ParseNestedMeta;
use syn::{
    Attribute, Data, DeriveInput, Expr, Fields, Ident, LitStr, Path, Token, parse_macro_input,
    parse_quote,
};

/// Implements `Message` and `Action`.
///
/// Attributes: `#[causet(type = "...")]` (required: the name recordings
/// use), `prefix = "..."`, `kind = "..."`, `log(level = "...", fields(...))`
/// and `crate = "..."` on the type; `kind`, `nested` and `log` on a variant.
#[proc_macro_derive(Action, attributes(causet))]
pub fn derive_action(input: TokenStream) -> TokenStream {
    derive(input, "Action")
}

/// Implements `Message` and `Effect`; attributes as for `Action`.
#[proc_macro_derive(Effect, attributes(causet))]
pub fn derive_effect(input: TokenStream) -> TokenStream {
    derive(input, "Effect")
}

/// Implements `Message` and `Event`; attributes as for `Action`.
#[proc_macro_derive(Event, attributes(causet))]
pub fn derive_event(input: TokenStream) -> TokenStream {
    derive(input, "Event")
}

/// Implements `Message` and `Output`; attributes as for `Action`.
#[proc_macro_derive(Output, attributes(causet))]
pub fn derive_output(input: TokenStream) -> TokenStream {
    derive(input, "Output")
}

fn derive(input: TokenStream, category: &str) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    expand(&input, category)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

#[derive(Default)]
struct TypeOptions {
    ty: Option<String>,
    prefix: Option<String>,
    kind: Option<String>,
    krate: Option<Path>,
    log: LogOptions,
}

#[derive(Default)]
struct VariantOptions {
    kind: Option<String>,
    nested: bool,
    log: LogOptions,
}

#[derive(Default)]
struct LogOptions {
    /// A `LogLevel` variant.
    level: Option<Ident>,
    /// `None` when `fields(...)` is absent, which `fields()` is not.
    fields: Option<Vec<LogField>>,
}

impl LogOptions {
    fn fields(&self) -> Vec<&LogField> {
        self.fields.iter().flatten().collect()
    }

    /// Of an enum's fields, those `variant` has: what a variant without
    /// `fields(...)` of its own logs.
    fn shared_with(&self, variant: &Fields) -> Vec<&LogField> {
        let mut fields = self.fields();
        fields.retain(|field| {
            let name = field.value.field(variant);
            name.is_some() && variant.iter().any(|f| f.ident == name)
        });
        fields
    }
}

struct LogField {
    name: String,
    value: LogValue,
    display: bool,
}

enum LogValue {
    /// One of the message's fields, by its name alone.
    Field(Ident),
    /// An expression over them; it may be just a field, or a constant.
    Expr(Expr),
}

impl LogValue {
    /// The one field of `fields` it names, if that is all it is.
    fn field(&self, fields: &Fields) -> Option<Ident> {
        let ident = match self {
            Self::Field(ident) => return Some(ident.clone()),
            Self::Expr(Expr::Path(path)) => path.path.get_ident()?,
            Self::Expr(_) => return None,
        };
        fields
            .iter()
            .any(|f| f.ident.as_ref() == Some(ident))
            .then(|| ident.clone())
    }
}

/// `log(level = "...", fields(...))`.
fn parse_log(meta: ParseNestedMeta<'_>, into: &mut LogOptions) -> syn::Result<()> {
    meta.parse_nested_meta(|inner| {
        if inner.path.is_ident("level") {
            let lit: LitStr = inner.value()?.parse()?;
            let level = match lit.value().as_str() {
                "trace" => "Trace",
                "debug" => "Debug",
                "info" => "Info",
                "warn" => "Warn",
                "error" => "Error",
                _ => {
                    return Err(syn::Error::new_spanned(
                        lit,
                        "expected `trace`, `debug`, `info`, `warn` or `error`",
                    ));
                }
            };
            into.level = Some(Ident::new(level, lit.span()));
        } else if inner.path.is_ident("fields") {
            let fields = into.fields.get_or_insert_default();
            let listed;
            syn::parenthesized!(listed in inner.input.fork());
            if listed.is_empty() {
                let _none;
                syn::parenthesized!(_none in inner.input);
            } else {
                inner.parse_nested_meta(|field| parse_field(field, fields))?;
            }
        } else {
            return Err(inner.error("expected `level` or `fields`"));
        }
        Ok(())
    })
}

/// `x`, `name = expr`, `display(x)`, `name = display(expr)` (or
/// `debug(...)`).
fn parse_field(field: ParseNestedMeta<'_>, into: &mut Vec<LogField>) -> syn::Result<()> {
    let single = |path: &Path| {
        path.get_ident()
            .cloned()
            .ok_or_else(|| syn::Error::new_spanned(path, "expected a field name"))
    };
    if field.input.peek(Token![=]) {
        let name = single(&field.path)?.to_string();
        let value: Expr = field.value()?.parse()?;
        let (value, display) = match value {
            Expr::Call(mut call) if call.args.len() == 1 => {
                let wrapper = match &*call.func {
                    Expr::Path(func) => func.path.get_ident().map(Ident::to_string),
                    _ => None,
                };
                match wrapper.as_deref() {
                    Some(form @ ("debug" | "display")) => {
                        let display = form == "display";
                        let arg = call.args.pop().expect("one argument").into_value();
                        (arg, display)
                    }
                    _ => (Expr::Call(call), false),
                }
            }
            value => (value, false),
        };
        into.push(LogField {
            name,
            value: LogValue::Expr(value),
            display,
        });
    } else if field.input.peek(syn::token::Paren) {
        let display = match single(&field.path)?.to_string().as_str() {
            "debug" => false,
            "display" => true,
            _ => return Err(field.error("expected `debug(field)` or `display(field)`")),
        };
        field.parse_nested_meta(|inner| {
            let binding = single(&inner.path)?;
            into.push(LogField {
                name: binding.to_string(),
                value: LogValue::Field(binding),
                display,
            });
            Ok(())
        })?;
    } else {
        let binding = single(&field.path)?;
        into.push(LogField {
            name: binding.to_string(),
            value: LogValue::Field(binding),
            display: false,
        });
    }
    Ok(())
}

/// The visitor calls for `log`, and the pattern bindings they need: the
/// fields named, or all of `fields` when an expression may use any.
fn log_calls(log: &[&LogField], fields: &Fields, krate: &Path) -> (Vec<Ident>, Tokens) {
    let mut bindings: Vec<Ident> = Vec::new();
    if log.iter().any(|f| f.value.field(fields).is_none()) {
        bindings.extend(fields.iter().filter_map(|f| f.ident.clone()));
    }
    let mut calls = Vec::new();
    for field in log {
        let name = &field.name;
        let value = match (field.value.field(fields), &field.value) {
            (Some(binding), _) => {
                if !bindings.contains(&binding) {
                    bindings.push(binding.clone());
                }
                quote!(#binding)
            }
            (None, LogValue::Expr(expr)) => quote!(&(#expr)),
            (None, LogValue::Field(_)) => unreachable!("a field is its own name"),
        };
        calls.push(if field.display {
            quote!(#krate::__derive::FieldVisitor::display(__causet_visitor, #name, #value);)
        } else {
            quote!(#krate::__derive::FieldVisitor::debug(__causet_visitor, #name, #value);)
        });
    }
    (bindings, quote!(#(#calls)*))
}

fn type_options(attrs: &[Attribute]) -> syn::Result<TypeOptions> {
    let mut options = TypeOptions::default();
    for attr in attrs.iter().filter(|a| a.path().is_ident("causet")) {
        attr.parse_nested_meta(|meta| {
            if meta.path.is_ident("type") {
                options.ty = Some(meta.value()?.parse::<LitStr>()?.value());
            } else if meta.path.is_ident("prefix") {
                options.prefix = Some(meta.value()?.parse::<LitStr>()?.value());
            } else if meta.path.is_ident("kind") {
                options.kind = Some(meta.value()?.parse::<LitStr>()?.value());
            } else if meta.path.is_ident("crate") {
                options.krate = Some(meta.value()?.parse::<LitStr>()?.parse()?);
            } else if meta.path.is_ident("log") {
                parse_log(meta, &mut options.log)?;
            } else {
                return Err(meta.error("expected `type`, `prefix`, `kind`, `crate` or `log`"));
            }
            Ok(())
        })?;
    }
    Ok(options)
}

fn variant_options(attrs: &[Attribute]) -> syn::Result<VariantOptions> {
    let mut options = VariantOptions::default();
    for attr in attrs.iter().filter(|a| a.path().is_ident("causet")) {
        attr.parse_nested_meta(|meta| {
            if meta.path.is_ident("kind") {
                options.kind = Some(meta.value()?.parse::<LitStr>()?.value());
            } else if meta.path.is_ident("nested") {
                options.nested = true;
            } else if meta.path.is_ident("log") {
                parse_log(meta, &mut options.log)?;
            } else {
                return Err(meta.error("expected `kind`, `nested` or `log`"));
            }
            Ok(())
        })?;
    }
    if options.nested && options.kind.is_some() {
        return Err(syn::Error::new(
            Span::call_site(),
            "a variant is either `nested` or has a `kind`, not both",
        ));
    }
    if options.nested && (options.log.level.is_some() || options.log.fields.is_some()) {
        return Err(syn::Error::new(
            Span::call_site(),
            "a `nested` variant logs as its inner message: no `log`",
        ));
    }
    Ok(options)
}

fn expand(input: &DeriveInput, category: &str) -> syn::Result<Tokens> {
    let options = type_options(&input.attrs)?;
    let ty = options.ty.clone().ok_or_else(|| {
        syn::Error::new_spanned(
            &input.ident,
            "missing `#[causet(type = \"...\")]`: the type's name",
        )
    })?;
    let krate = options
        .krate
        .clone()
        .unwrap_or_else(|| parse_quote!(::causet));
    let prefix = options.prefix.clone().unwrap_or_else(|| {
        ty.rsplit_once('.')
            .map_or_else(|| ty.clone(), |(prefix, _)| prefix.to_string())
    });

    let level_of = |level: &Option<Ident>| {
        level
            .as_ref()
            .or(options.log.level.as_ref())
            .map(|l| quote!(#krate::__derive::LogLevel::#l))
    };
    let debug_level = quote!(#krate::__derive::LogLevel::Debug);
    // `log_level` and `log_fields` bodies; `None` keeps the trait's default.
    let mut log_level = None;
    let mut log_fields = None;
    let named_only = |fields: &Fields, span: &dyn ToTokens| match fields {
        Fields::Named(_) | Fields::Unit => Ok(()),
        Fields::Unnamed(_) => Err(syn::Error::new_spanned(
            span,
            "log fields name named fields",
        )),
    };

    let kind = match &input.data {
        Data::Struct(data) => {
            log_level = level_of(&None);
            if !options.log.fields().is_empty() {
                named_only(&data.fields, &input.ident)?;
                let (bindings, calls) = log_calls(&options.log.fields(), &data.fields, &krate);
                log_fields = Some(quote!(let Self { #(#bindings,)* .. } = self; #calls));
            }
            let kind = options.kind.clone().unwrap_or_else(|| ty.clone());
            quote!(#kind)
        }
        Data::Enum(data) => {
            if options.kind.is_some() {
                return Err(syn::Error::new_spanned(
                    &input.ident,
                    "a type-level `kind` applies to structs; give enum variants `kind`, or set `prefix`",
                ));
            }
            for field in options.log.fields() {
                let shared = |v: &syn::Variant| {
                    let shared = options.log.shared_with(&v.fields);
                    shared.iter().any(|f| std::ptr::eq(*f, field))
                };
                if !data.variants.iter().any(shared) {
                    return Err(syn::Error::new_spanned(
                        &input.ident,
                        format!(
                            "no variant has the enum's log field `{}`; expressions go on the variants",
                            field.name
                        ),
                    ));
                }
            }
            if data.variants.is_empty() {
                quote!(match *self {})
            } else {
                let mut arms = Vec::new();
                let (mut level_arms, mut field_arms) = (Vec::new(), Vec::new());
                let (mut any_level, mut any_fields) = (false, false);
                for variant in &data.variants {
                    let ident = &variant.ident;
                    let variant_options = variant_options(&variant.attrs)?;
                    if variant_options.nested {
                        match &variant.fields {
                            Fields::Unnamed(fields) if fields.unnamed.len() == 1 => {
                                arms.push(
                                    quote!(Self::#ident(inner) => #krate::Message::kind(inner)),
                                );
                                level_arms.push(quote!(Self::#ident(inner) => #krate::Message::log_level(inner)));
                                field_arms.push(
                                    quote!(Self::#ident(inner) => #krate::Message::log_fields(inner, __causet_visitor)),
                                );
                                (any_level, any_fields) = (true, true);
                            }
                            _ => {
                                return Err(syn::Error::new_spanned(
                                    variant,
                                    "a `nested` variant holds exactly one unnamed field: the inner message",
                                ));
                            }
                        }
                    } else {
                        let kind = variant_options.kind.unwrap_or_else(|| {
                            format!("{prefix}.{}", snake_case(&ident.to_string()))
                        });
                        let pattern = match &variant.fields {
                            Fields::Unit => quote!(Self::#ident),
                            Fields::Unnamed(_) => quote!(Self::#ident(..)),
                            Fields::Named(_) => quote!(Self::#ident { .. }),
                        };
                        arms.push(quote!(#pattern => #kind));
                        let level = level_of(&variant_options.log.level);
                        any_level |= level.is_some();
                        let level = level.unwrap_or_else(|| debug_level.clone());
                        level_arms.push(quote!(#pattern => #level));
                        let logged = match &variant_options.log.fields {
                            Some(_) => variant_options.log.fields(),
                            None => options.log.shared_with(&variant.fields),
                        };
                        if logged.is_empty() {
                            field_arms.push(quote!(#pattern => {}));
                        } else {
                            named_only(&variant.fields, variant)?;
                            any_fields = true;
                            let (bindings, calls) = log_calls(&logged, &variant.fields, &krate);
                            field_arms
                                .push(quote!(Self::#ident { #(#bindings,)* .. } => { #calls }));
                        }
                    }
                }
                if any_level {
                    log_level = Some(quote!(match self { #(#level_arms,)* }));
                }
                if any_fields {
                    log_fields = Some(quote!(match self { #(#field_arms,)* }));
                }
                quote!(match self { #(#arms,)* })
            }
        }
        Data::Union(_) => {
            return Err(syn::Error::new_spanned(
                &input.ident,
                "messages are structs or enums",
            ));
        }
    };

    let name = &input.ident;
    let category = Ident::new(category, Span::call_site());
    let (impl_generics, type_generics, where_clause) = input.generics.split_for_impl();
    let log_level =
        log_level.map(|body| quote!(fn log_level(&self) -> #krate::__derive::LogLevel { #body }));
    let log_fields = log_fields.map(|body| {
        quote! {
            // An expression has every field in scope, used or not.
            #[allow(unused_variables, deprecated)]
            fn log_fields(&self, __causet_visitor: &mut dyn #krate::__derive::FieldVisitor) { #body }
        }
    });
    Ok(quote! {
        impl #impl_generics #krate::Message for #name #type_generics #where_clause {
            const TYPE: &'static str = #ty;
            fn kind(&self) -> &'static str {
                #kind
            }
            #log_level
            #log_fields
        }
        impl #impl_generics #krate::#category for #name #type_generics #where_clause {}
    })
}

fn snake_case(name: &str) -> String {
    let mut out = String::new();
    for (i, c) in name.chars().enumerate() {
        if c.is_uppercase() {
            if i > 0 {
                out.push('_');
            }
            out.extend(c.to_lowercase());
        } else {
            out.push(c);
        }
    }
    out
}
