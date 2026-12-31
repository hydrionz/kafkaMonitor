//! 过滤匹配（BR-M06、Q-15/Q-17）：始终按自动模式文本判定；正则为 Rust `regex` 语法。

use regex::Regex;

use crate::error::{ErrorCode, KmError, KmResult};
use crate::model::{FilterCriteria, FilterField, FilterMode};

enum Matcher {
    Substring(String),
    Regex(Regex),
}

pub struct CompiledFilter {
    fields: Vec<FilterField>,
    matcher: Option<Matcher>,
}

/// 每条记录的过滤输入（各文本字段均已按"自动模式"规则生成；null 字段为 None）。
pub struct RecordFilterInput {
    pub offset: String,
    pub key_auto: Option<String>,
    pub value_auto: Option<String>,
    pub header_keys: Vec<String>,
    pub header_values: Vec<Option<String>>,
}

impl CompiledFilter {
    pub fn compile(criteria: &FilterCriteria) -> KmResult<Self> {
        let query = &criteria.query;
        if query.is_empty() || criteria.fields.is_empty() {
            return Ok(Self {
                fields: Vec::new(),
                matcher: None,
            });
        }
        let matcher = match criteria.mode {
            FilterMode::Substring => Matcher::Substring(query.to_lowercase()),
            FilterMode::Regex => match Regex::new(query) {
                Ok(re) => Matcher::Regex(re),
                Err(e) => {
                    return Err(KmError::new(
                        ErrorCode::InvalidRegex,
                        format!("正则表达式非法：{e}"),
                    )
                    .field("query")
                    .hint("请修正表达式；采用 Rust regex 语法（线性时间，不支持环视与反向引用）"));
                }
            },
        };
        Ok(Self {
            fields: criteria.fields.clone(),
            matcher: Some(matcher),
        })
    }

    pub fn is_trivial(&self) -> bool {
        self.matcher.is_none()
    }

    fn test(&self, s: &str) -> bool {
        match &self.matcher {
            Some(Matcher::Regex(re)) => re.is_match(s),
            Some(Matcher::Substring(needle)) => s.to_lowercase().contains(needle.as_str()),
            None => true,
        }
    }

    pub fn matches(&self, rec: &RecordFilterInput) -> bool {
        if self.matcher.is_none() {
            return true;
        }
        for field in &self.fields {
            let hit = match field {
                FilterField::Offset => self.test(&rec.offset),
                FilterField::Key => rec
                    .key_auto
                    .as_deref()
                    .map(|t| self.test(t))
                    .unwrap_or(false),
                FilterField::Value => rec
                    .value_auto
                    .as_deref()
                    .map(|t| self.test(t))
                    .unwrap_or(false),
                FilterField::HeaderKey => rec.header_keys.iter().any(|k| self.test(k)),
                FilterField::HeaderValue => rec
                    .header_values
                    .iter()
                    .any(|v| v.as_deref().map(|t| self.test(t)).unwrap_or(false)),
            };
            if hit {
                return true;
            }
        }
        false
    }
}
