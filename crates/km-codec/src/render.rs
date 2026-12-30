//! 详情渲染（BR-M07/M09；02 §8.4）：auto / text / hex / json / xml。
//! auto：可完整 UTF-8 解码且可打印 → 文本，否则 Hex；JSON/XML 美化仅在合法时可用。

use km_core::model::{Capabilities, RenderFormat, RenderedField};
use km_core::rules::content_type::auto_text;
use quick_xml::events::Event;

fn hex_dump_limited(bytes: &[u8], max_output_bytes: Option<usize>) -> String {
    let n = match max_output_bytes {
        Some(max_out) => bytes.len().min(max_out / 3 + 16),
        None => bytes.len(),
    };
    let mut out = String::with_capacity(n * 4);
    let mut off = 0usize;
    while off < n {
        let end = (off + 16).min(n);
        let row = &bytes[off..end];
        out.push_str(&format!("{off:08X}  "));
        let mut hex = String::with_capacity(48);
        for (i, b) in row.iter().enumerate() {
            if i > 0 {
                hex.push(' ');
            }
            hex.push_str(&format!("{b:02X}"));
        }
        // 与原型/常见 hexdump 对齐：hex 区固定 47 宽（16 字节 × 3 - 1）
        let pad = 47usize.saturating_sub(hex.len());
        out.push_str(&hex);
        for _ in 0..pad {
            out.push(' ');
        }
        out.push_str("  |");
        for b in row {
            if (0x20..=0x7E).contains(b) {
                out.push(*b as char);
            } else {
                out.push('.');
            }
        }
        out.push_str("|\n");
        off = end;
    }
    if out.ends_with('\n') {
        out.pop();
    }
    out
}

pub fn hex_dump(bytes: &[u8]) -> String {
    hex_dump_limited(bytes, None)
}

pub fn truncate_utf8(s: &str, max_bytes: usize) -> &str {
    if s.len() <= max_bytes {
        return s;
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

// ---------------------------------------------------------------------------
// XML：合法性与美化（基于 quick-xml；与原型 prettyXml 输出风格一致）
// ---------------------------------------------------------------------------

enum XmlNode {
    Element {
        name: String,
        attrs: Vec<(String, String)>,
        children: Vec<XmlNode>,
    },
    Text(String),
}

fn attrs_of(
    e: &quick_xml::events::BytesStart<'_>,
) -> Option<Vec<(String, String)>> {
    let mut out = Vec::new();
    for attr in e.attributes().with_checks(false) {
        let attr = attr.ok()?;
        let key = attr.key.as_ref().to_string();
        let value = attr
            .normalized_value(quick_xml::XmlVersion::Implicit1_0)
            .ok()?
            .into_owned();
        out.push((key, value));
    }
    Some(out)
}

fn push_node(stack: &mut Vec<XmlNode>, root: &mut Option<XmlNode>, node: XmlNode) -> Option<()> {
    match stack.last_mut() {
        Some(parent) => {
            if let Some(XmlNode::Element { children, .. }) = Some(parent) {
                // 合并相邻文本节点（实体引用会拆分文本）
                if let (Some(XmlNode::Text(prev)), XmlNode::Text(next)) = (children.last_mut(), &node) {
                    prev.push_str(next);
                    return Some(());
                }
                children.push(node);
            }
            Some(())
        }
        None => {
            if root.is_some() {
                // 多个根元素或根元素后的非空白文本 → 非法
                match &node {
                    XmlNode::Text(t) if t.trim().is_empty() => Some(()),
                    _ => None,
                }
            } else {
                match &node {
                    XmlNode::Text(t) if t.trim().is_empty() => Some(()),
                    XmlNode::Text(_) => None,
                    _ => {
                        *root = Some(node);
                        Some(())
                    }
                }
            }
        }
    }
}

fn push_text(stack: &mut Vec<XmlNode>, root: &mut Option<XmlNode>, text: String) -> Option<()> {
    push_node(stack, root, XmlNode::Text(text))
}

fn parse_xml_tree(text: &str) -> Option<XmlNode> {
    let trimmed = text.trim();
    if !trimmed.starts_with('<') {
        return None;
    }
    let mut reader = quick_xml::Reader::from_str(text);
    let mut stack: Vec<XmlNode> = Vec::new();
    let mut root: Option<XmlNode> = None;
    loop {
        match reader.read_event() {
            Ok(Event::Start(e)) => {
                let name = e.name().as_ref().to_string();
                let attrs = attrs_of(&e)?;
                stack.push(XmlNode::Element {
                    name,
                    attrs,
                    children: Vec::new(),
                });
            }
            Ok(Event::Empty(e)) => {
                let name = e.name().as_ref().to_string();
                let attrs = attrs_of(&e)?;
                push_node(
                    &mut stack,
                    &mut root,
                    XmlNode::Element {
                        name,
                        attrs,
                        children: Vec::new(),
                    },
                )?;
            }
            Ok(Event::End(_)) => {
                let node = stack.pop()?;
                push_node(&mut stack, &mut root, node)?;
            }
            Ok(Event::Text(t)) => {
                let raw = t.into_inner();
                let decoded = quick_xml::escape::unescape(&raw).ok()?.into_owned();
                push_text(&mut stack, &mut root, decoded)?;
            }
            Ok(Event::CData(c)) => {
                let s = c.into_inner().into_owned();
                push_text(&mut stack, &mut root, s)?;
            }
            Ok(Event::GeneralRef(r)) => {
                let s = if r.is_char_ref() {
                    r.resolve_char_ref().ok()??.to_string()
                } else {
                    match r.into_inner().as_ref() {
                        "amp" => "&".to_string(),
                        "lt" => "<".to_string(),
                        "gt" => ">".to_string(),
                        "quot" => "\"".to_string(),
                        "apos" => "'".to_string(),
                        _ => return None,
                    }
                };
                push_text(&mut stack, &mut root, s)?;
            }
            Ok(Event::Eof) => break,
            Ok(_) => {} // Decl / PI / Comment / DocType
            Err(_) => return None,
        }
    }
    if !stack.is_empty() {
        return None;
    }
    root
}

fn render_xml_node(node: &XmlNode, depth: usize, out: &mut String) {
    let pad = "  ".repeat(depth);
    match node {
        XmlNode::Text(t) => {
            let t = t.trim();
            if !t.is_empty() {
                out.push_str(&pad);
                out.push_str(t);
            }
        }
        XmlNode::Element {
            name,
            attrs,
            children,
        } => {
            out.push_str(&pad);
            out.push('<');
            out.push_str(name);
            for (k, v) in attrs {
                out.push(' ');
                out.push_str(k);
                out.push_str("=\"");
                out.push_str(v);
                out.push('"');
            }
            let kids: Vec<&XmlNode> = children
                .iter()
                .filter(|c| match c {
                    XmlNode::Text(t) => !t.trim().is_empty(),
                    _ => true,
                })
                .collect();
            if kids.is_empty() {
                out.push_str("/>");
                return;
            }
            if kids.len() == 1 {
                if let XmlNode::Text(t) = kids[0] {
                    out.push('>');
                    out.push_str(t.trim());
                    out.push_str("</");
                    out.push_str(name);
                    out.push('>');
                    return;
                }
            }
            out.push_str(">\n");
            for (i, kid) in kids.iter().enumerate() {
                if i > 0 {
                    out.push('\n');
                }
                render_xml_node(kid, depth + 1, out);
            }
            out.push('\n');
            out.push_str(&pad);
            out.push_str("</");
            out.push_str(name);
            out.push('>');
        }
    }
}

// ---------------------------------------------------------------------------
// render_field
// ---------------------------------------------------------------------------

fn null_field() -> RenderedField {
    RenderedField {
        content: "null".to_string(),
        total_bytes: 0,
        truncated: false,
        format_applied: false,
        unavailable_reason: Some("该字段为 null（墓碑消息 / 空值），没有字节内容".to_string()),
        capabilities: Capabilities {
            json: false,
            xml: false,
        },
    }
}

pub fn render_field(bytes: Option<&[u8]>, format: RenderFormat, limit_bytes: u64) -> RenderedField {
    let Some(bytes) = bytes else {
        return null_field();
    };
    let total_bytes = bytes.len() as u64;
    let limit = limit_bytes as usize;
    let text = auto_text(bytes);
    let json_ok = text
        .as_deref()
        .map(|t| serde_json::from_str::<serde_json::Value>(t).is_ok())
        .unwrap_or(false);
    let xml_parsed = text
        .as_deref()
        .and_then(|t| parse_xml_tree(t))
        .map(|root| {
            let mut out = String::new();
            render_xml_node(&root, 0, &mut out);
            out
        });
    let capabilities = Capabilities {
        json: json_ok,
        xml: xml_parsed.is_some(),
    };
    let truncated = total_bytes > limit_bytes;
    let hex_cap = if truncated { Some(limit) } else { None };
    let hex_fallback = || match hex_cap {
        Some(cap) => hex_dump_limited(bytes, Some(cap)),
        None => hex_dump_limited(bytes, None),
    };

    let (mut content, format_applied, unavailable_reason) = match format {
        RenderFormat::Auto => (
            match &text {
                Some(t) => t.clone(),
                None => hex_fallback(),
            },
            true,
            None,
        ),
        RenderFormat::Text => match &text {
            Some(t) => (t.clone(), true, None),
            None => (
                hex_fallback(),
                false,
                Some("内容不是可打印的 UTF-8 文本，已回退为 Hex 显示（BR-M07）".to_string()),
            ),
        },
        RenderFormat::Hex => (hex_dump_limited(bytes, hex_cap), true, None),
        RenderFormat::Json => {
            let pretty = if json_ok {
                text.as_deref()
                    .and_then(|t| serde_json::from_str::<serde_json::Value>(t).ok())
                    .and_then(|v| serde_json::to_string_pretty(&v).ok())
            } else {
                None
            };
            match pretty {
                Some(p) => (p, true, None),
                None => (
                    match &text {
                        Some(t) => t.clone(),
                        None => hex_fallback(),
                    },
                    false,
                    Some("内容不是合法 JSON，无法美化显示（BR-M07）".to_string()),
                ),
            }
        }
        RenderFormat::Xml => match xml_parsed {
            Some(p) => (p, true, None),
            None => (
                match &text {
                    Some(t) => t.clone(),
                    None => hex_fallback(),
                },
                false,
                Some("内容不是合法 XML，无法美化显示（BR-M07）".to_string()),
            ),
        },
    };

    if truncated && content.len() > limit {
        content = truncate_utf8(&content, limit).to_string();
    }

    RenderedField {
        content,
        total_bytes,
        truncated,
        format_applied,
        unavailable_reason,
        capabilities,
    }
}
