//! `syn`-based extraction of one source file into the [`Parsed`] shape.
//!
//! References are read from **path-qualified `use` trees** only — never by scanning prose for
//! capitalised words (the name-collision defect the earlier catalog once hit). Name resolution of
//! those paths to concrete pages happens later, in [`crate::resolve`].

use std::collections::BTreeMap;

use syn::punctuated::Punctuated;
use syn::visit::Visit;
use syn::{Expr, ImplItem, Item, UseTree};

use crate::model::{
    DeclaredRedactor, DeclaredRedactorClass, Item as ModelItem, ItemKind, Method, ModDecl,
    TraitImpl, UseLeaf,
};
use crate::util::{doc_first_paragraph, tidy_tokens, vis_str};

/// Everything the renderer/resolver needs from a single `*.rs` file.
#[derive(Default)]
pub struct Parsed {
    pub module_doc: Option<String>,
    pub items: Vec<ModelItem>,
    pub methods: Vec<Method>,
    pub trait_impls: Vec<TraitImpl>,
    pub uses: Vec<UseLeaf>,
    pub child_mods: Vec<ModDecl>,
    pub redactors: Vec<DeclaredRedactor>,
}

/// Parse `src` (a whole file's text). A syntactically-invalid file yields an empty [`Parsed`]
/// rather than aborting the whole run — a best-effort catalog is better than none.
pub fn parse_file(src: &str) -> Parsed {
    let file = match syn::parse_file(src) {
        Ok(f) => f,
        Err(_) => return Parsed::default(),
    };
    let mut out = Parsed {
        module_doc: doc_first_paragraph(&file.attrs),
        ..Parsed::default()
    };
    collect(&file.items, "", &[], &mut out);
    out.child_mods = collect_mod_decls(&file.items);
    collect_redactors(&file.items, &mut out.redactors);
    out.redactors.sort_by(|a, b| a.type_name.cmp(&b.type_name));

    out.items.sort_by_key(|i| (i.kind, i.name.to_lowercase()));
    out.methods.sort_by(|a, b| {
        (a.impl_ty.to_lowercase(), a.name.to_lowercase())
            .cmp(&(b.impl_ty.to_lowercase(), b.name.to_lowercase()))
    });
    out.trait_impls.sort_by(|a, b| {
        (a.type_name.to_lowercase(), a.trait_name.to_lowercase())
            .cmp(&(b.type_name.to_lowercase(), b.trait_name.to_lowercase()))
    });
    out
}

/// Walk items, flattening inline-module members with a `mod::` display prefix. `mod_stack` is
/// the inline-module path of the items being walked (for [`UseLeaf::in_module`]).
fn collect(items: &[Item], prefix: &str, mod_stack: &[String], out: &mut Parsed) {
    for item in items {
        match item {
            Item::Use(u) => {
                let mut leaves = Vec::new();
                flatten_use(&u.tree, &mut Vec::new(), &mut leaves);
                out.uses.extend(leaves.into_iter().map(|path| UseLeaf {
                    in_module: mod_stack.to_vec(),
                    path,
                }));
            }
            Item::Const(c) => out.items.push(ModelItem {
                kind: ItemKind::Constant,
                name: format!("{prefix}{}", c.ident),
                vis: vis_str(&c.vis),
                signature: None,
                doc: doc_first_paragraph(&c.attrs),
            }),
            Item::Static(s) => out.items.push(ModelItem {
                kind: ItemKind::Static,
                name: format!("{prefix}{}", s.ident),
                vis: vis_str(&s.vis),
                signature: None,
                doc: doc_first_paragraph(&s.attrs),
            }),
            Item::Struct(s) => out.items.push(ModelItem {
                kind: ItemKind::Struct,
                name: format!("{prefix}{}", s.ident),
                vis: vis_str(&s.vis),
                signature: None,
                doc: doc_first_paragraph(&s.attrs),
            }),
            Item::Enum(e) => out.items.push(ModelItem {
                kind: ItemKind::Enum,
                name: format!("{prefix}{}", e.ident),
                vis: vis_str(&e.vis),
                signature: None,
                doc: doc_first_paragraph(&e.attrs),
            }),
            Item::Union(u) => out.items.push(ModelItem {
                kind: ItemKind::Union,
                name: format!("{prefix}{}", u.ident),
                vis: vis_str(&u.vis),
                signature: None,
                doc: doc_first_paragraph(&u.attrs),
            }),
            Item::Trait(t) => out.items.push(ModelItem {
                kind: ItemKind::Trait,
                name: format!("{prefix}{}", t.ident),
                vis: vis_str(&t.vis),
                signature: None,
                doc: doc_first_paragraph(&t.attrs),
            }),
            Item::TraitAlias(t) => out.items.push(ModelItem {
                kind: ItemKind::Trait,
                name: format!("{prefix}{}", t.ident),
                vis: vis_str(&t.vis),
                signature: None,
                doc: doc_first_paragraph(&t.attrs),
            }),
            Item::Type(t) => out.items.push(ModelItem {
                kind: ItemKind::TypeAlias,
                name: format!("{prefix}{}", t.ident),
                vis: vis_str(&t.vis),
                signature: None,
                doc: doc_first_paragraph(&t.attrs),
            }),
            Item::Fn(f) => out.items.push(ModelItem {
                kind: ItemKind::Function,
                name: format!("{prefix}{}", f.sig.ident),
                vis: vis_str(&f.vis),
                signature: Some(tidy_tokens(&f.sig)),
                doc: doc_first_paragraph(&f.attrs),
            }),
            Item::Macro(m) => {
                if let Some(ident) = &m.ident {
                    out.items.push(ModelItem {
                        kind: ItemKind::Macro,
                        name: format!("{prefix}{ident}"),
                        // `macro_rules!` visibility is `#[macro_export]`, not a `pub` token.
                        vis: if has_macro_export(&m.attrs) {
                            "pub".to_string()
                        } else {
                            String::new()
                        },
                        signature: None,
                        doc: doc_first_paragraph(&m.attrs),
                    });
                }
            }
            Item::Mod(m) => {
                // `#[cfg(test)]` modules are test scaffolding, not catalogued surface — the
                // catalog documents the shipped module; their items and `use`s are skipped.
                if is_cfg_test(&m.attrs) {
                    continue;
                }
                out.items.push(ModelItem {
                    kind: ItemKind::Module,
                    name: format!("{prefix}{}", m.ident),
                    vis: vis_str(&m.vis),
                    signature: None,
                    doc: doc_first_paragraph(&m.attrs),
                });
                if let Some((_, inner)) = &m.content {
                    let nested = format!("{prefix}{}::", m.ident);
                    let mut stack = mod_stack.to_vec();
                    stack.push(m.ident.to_string());
                    collect(inner, &nested, &stack, out);
                }
            }
            Item::Impl(im) => collect_impl(im, out),
            _ => {}
        }
    }
}

/// Every `impl ContentRedactor for Type` among `items`, inline modules included.
fn collect_redactors(items: &[Item], out: &mut Vec<DeclaredRedactor>) {
    // The text constants of this scope, so a class that names one shows its value.
    let constants: BTreeMap<String, String> = items
        .iter()
        .filter_map(|item| match item {
            Item::Const(c) => Some((c.ident.to_string(), literal(&c.expr, &BTreeMap::new())?)),
            _ => None,
        })
        .collect();
    for item in items {
        match item {
            Item::Mod(m) if !is_cfg_test(&m.attrs) => {
                if let Some((_, inner)) = &m.content {
                    collect_redactors(inner, out);
                }
            }
            Item::Impl(im)
                if im.trait_.as_ref().is_some_and(|(_, path, _)| {
                    path.segments
                        .last()
                        .is_some_and(|s| s.ident == "ContentRedactor")
                }) =>
            {
                let mut visitor = ClassLiterals {
                    constants: &constants,
                    classes: Vec::new(),
                };
                for member in &im.items {
                    if let ImplItem::Fn(f) = member {
                        if f.sig.ident == "classes" {
                            visitor.visit_block(&f.block);
                        }
                    }
                }
                out.push(DeclaredRedactor {
                    type_name: short_type(&tidy_tokens(&im.self_ty)),
                    classes: visitor.classes,
                });
            }
            _ => {}
        }
    }
}

/// Gathers the `RedactionClass { .. }` expressions of a `classes()` body.
struct ClassLiterals<'a> {
    constants: &'a BTreeMap<String, String>,
    classes: Vec<DeclaredRedactorClass>,
}

impl<'ast> Visit<'ast> for ClassLiterals<'_> {
    fn visit_expr_struct(&mut self, node: &'ast syn::ExprStruct) {
        if node
            .path
            .segments
            .last()
            .is_none_or(|s| s.ident != "RedactionClass")
        {
            syn::visit::visit_expr_struct(self, node);
            return;
        }
        let field = |name: &str| {
            node.fields
                .iter()
                .find(|f| matches!(&f.member, syn::Member::Named(ident) if ident == name))
                .map(|f| &f.expr)
        };
        let shown = |name: &str| {
            field(name)
                .map(|e| literal(e, self.constants).unwrap_or_else(|| tidy_tokens(e)))
                .unwrap_or_default()
        };
        self.classes.push(DeclaredRedactorClass {
            code: shown("code"),
            description: shown("description"),
            paths: field("paths").and_then(|e| literal_list(e, self.constants)),
        });
    }

    /// `vec![..]` holds its elements as raw tokens.
    fn visit_macro(&mut self, node: &'ast syn::Macro) {
        if let Ok(elements) =
            node.parse_body_with(Punctuated::<Expr, syn::Token![,]>::parse_terminated)
        {
            for element in &elements {
                self.visit_expr(element);
            }
        }
    }
}

/// The text an expression is written as: a string literal, a named constant, or either behind a
/// conversion (`.into()`, `Cow::Borrowed(..)`).
fn literal(expr: &Expr, constants: &BTreeMap<String, String>) -> Option<String> {
    match expr {
        Expr::Lit(syn::ExprLit {
            lit: syn::Lit::Str(text),
            ..
        }) => Some(text.value()),
        Expr::Reference(r) => literal(&r.expr, constants),
        Expr::MethodCall(call)
            if ["into", "to_string", "to_owned"]
                .iter()
                .any(|m| call.method == m) =>
        {
            literal(&call.receiver, constants)
        }
        Expr::Call(call) if call.args.len() == 1 => literal(&call.args[0], constants),
        Expr::Path(path) => constants
            .get(&path.path.segments.last()?.ident.to_string())
            .cloned(),
        _ => None,
    }
}

/// The elements of a written-out list (`vec![..]`, `Vec::new()`); `None` when it is computed.
fn literal_list(expr: &Expr, constants: &BTreeMap<String, String>) -> Option<Vec<String>> {
    match expr {
        Expr::Macro(m) if m.mac.path.is_ident("vec") => m
            .mac
            .parse_body_with(Punctuated::<Expr, syn::Token![,]>::parse_terminated)
            .ok()?
            .iter()
            .map(|e| literal(e, constants))
            .collect(),
        Expr::Call(call) if call.args.is_empty() => Some(Vec::new()),
        _ => None,
    }
}

/// Harvest methods + the `impl Trait for Type` relationship from one `impl` block.
fn collect_impl(im: &syn::ItemImpl, out: &mut Parsed) {
    let ty = tidy_tokens(&im.self_ty);
    let type_name = short_type(&ty);
    if let Some((_, path, _)) = &im.trait_ {
        out.trait_impls.push(TraitImpl {
            trait_name: short_type(&tidy_tokens(path)),
            type_name: type_name.clone(),
        });
    }
    for it in &im.items {
        if let ImplItem::Fn(f) = it {
            out.methods.push(Method {
                impl_ty: type_name.clone(),
                name: f.sig.ident.to_string(),
                vis: vis_str(&f.vis),
                signature: tidy_tokens(&f.sig),
                doc: doc_first_paragraph(&f.attrs),
            });
        }
    }
}

fn has_macro_export(attrs: &[syn::Attribute]) -> bool {
    attrs.iter().any(|a| a.path().is_ident("macro_export"))
}

/// True for `#[cfg(test)]` (exactly — compound predicates like `cfg(all(test, …))` stay in).
fn is_cfg_test(attrs: &[syn::Attribute]) -> bool {
    attrs.iter().any(|a| {
        a.path().is_ident("cfg")
            && matches!(&a.meta, syn::Meta::List(l) if l.tokens.to_string().trim() == "test")
    })
}

/// Drop generic arguments and leading path segments from a rendered type so relationships and
/// method groupings key on the bare type name (`Vec<Foo>` → `Vec`, `a::b::Ty` → `Ty`).
fn short_type(ty: &str) -> String {
    let head = ty.split(['<', ' ']).next().unwrap_or(ty);
    head.rsplit("::").next().unwrap_or(head).to_string()
}

/// Flatten a `use` tree into one `Vec<String>` per imported leaf (rename ignored, glob → `*`).
fn flatten_use(tree: &UseTree, prefix: &mut Vec<String>, out: &mut Vec<Vec<String>>) {
    match tree {
        UseTree::Path(p) => {
            prefix.push(p.ident.to_string());
            flatten_use(&p.tree, prefix, out);
            prefix.pop();
        }
        UseTree::Name(n) => {
            let mut leaf = prefix.clone();
            leaf.push(n.ident.to_string());
            out.push(leaf);
        }
        UseTree::Rename(r) => {
            let mut leaf = prefix.clone();
            leaf.push(r.ident.to_string());
            out.push(leaf);
        }
        UseTree::Glob(_) => {
            let mut leaf = prefix.clone();
            leaf.push("*".to_string());
            out.push(leaf);
        }
        UseTree::Group(g) => {
            for t in &g.items {
                flatten_use(t, prefix, out);
            }
        }
    }
}

/// Top-level `mod` declarations (with nested children for inline modules), for module-tree
/// building in [`crate::workspace`].
fn collect_mod_decls(items: &[Item]) -> Vec<ModDecl> {
    let mut out = Vec::new();
    for item in items {
        if let Item::Mod(m) = item {
            if is_cfg_test(&m.attrs) {
                continue;
            }
            let (inline, children) = match &m.content {
                Some((_, inner)) => (true, collect_mod_decls(inner)),
                None => (false, Vec::new()),
            };
            out.push(ModDecl {
                name: m.ident.to_string(),
                inline,
                children,
            });
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_redactors_literal_classes_are_read() {
        let parsed = parse_file(
            r#"
            pub const CODE: &str = "SUTRA.REDACT.SAMPLE";
            impl ContentRedactor for Written {
                fn classes(&self) -> Vec<RedactionClass> {
                    vec![
                        RedactionClass {
                            code: CODE.into(),
                            description: "Named values.".into(),
                            paths: vec!["/a".to_string(), "/b/*".into()],
                        },
                        RedactionClass {
                            code: Cow::Borrowed("SUTRA.REDACT.OTHER"),
                            description: "By content.".into(),
                            paths: Vec::new(),
                        },
                    ]
                }
            }
            impl sutra_redactor_spi::ContentRedactor for Computed {
                fn classes(&self) -> Vec<RedactionClass> {
                    let paths = self.paths();
                    vec![RedactionClass { code: CODE.into(), description: "x".into(), paths }]
                }
            }
            impl ContentRedactor for Silent {}
            #[cfg(test)]
            mod tests {
                impl ContentRedactor for Stub {}
            }
            "#,
        );
        let names: Vec<&str> = parsed
            .redactors
            .iter()
            .map(|r| r.type_name.as_str())
            .collect();
        assert_eq!(names, ["Computed", "Silent", "Written"]);
        assert_eq!(parsed.redactors[0].classes[0].paths, None);
        assert!(parsed.redactors[1].classes.is_empty());
        let written = &parsed.redactors[2].classes;
        assert_eq!(written.len(), 2);
        assert_eq!(written[0].code, "SUTRA.REDACT.SAMPLE");
        assert_eq!(written[0].description, "Named values.");
        assert_eq!(
            written[0].paths,
            Some(vec!["/a".to_string(), "/b/*".to_string()])
        );
        assert_eq!(written[1].code, "SUTRA.REDACT.OTHER");
        assert_eq!(written[1].paths, Some(Vec::new()));
    }
}
