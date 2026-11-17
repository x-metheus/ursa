//! One developer-owned Markdown template, reloaded at each model run.

use std::path::{Path, PathBuf};

use server::BackgroundRun;

pub fn default_path() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("prompts/default.md")
}

pub fn configured_path() -> Result<PathBuf, String> {
    let path = match std::env::var("URSA_SYSTEM_PROMPT_FILE") {
        Ok(value) if !value.trim().is_empty() => PathBuf::from(value.trim()),
        Ok(_) => return Err("URSA_SYSTEM_PROMPT_FILE must not be blank".into()),
        Err(std::env::VarError::NotPresent) => default_path(),
        Err(error) => return Err(format!("URSA_SYSTEM_PROMPT_FILE: {error}")),
    };
    if path.is_absolute() {
        Ok(path)
    } else {
        std::env::current_dir()
            .map(|cwd| cwd.join(path))
            .map_err(|error| format!("resolve URSA_SYSTEM_PROMPT_FILE: {error}"))
    }
}

pub struct Defaults {
    sections: std::collections::BTreeMap<String, String>,
}

impl Defaults {
    pub fn load(path: &Path) -> Result<Self, String> {
        let text = std::fs::read_to_string(path)
            .map_err(|error| format!("developer prompt {}: {error}", path.display()))?;
        let mut sections = std::collections::BTreeMap::new();
        let mut current: Option<String> = None;
        for line in text.lines() {
            if let Some(name) = line.strip_prefix("## ") {
                let name = name.trim();
                if ![
                    "rules",
                    "persona",
                    "spoken",
                    "background",
                    "job",
                    "scheduling",
                ]
                .contains(&name)
                    || sections.contains_key(name)
                {
                    return Err(format!(
                        "developer prompt {}: unknown or duplicate section {name:?}",
                        path.display()
                    ));
                }
                sections.insert(name.to_string(), String::new());
                current = Some(name.to_string());
            } else if let Some(name) = &current {
                let section = sections.get_mut(name).expect("section inserted above");
                section.push_str(line);
                section.push('\n');
            }
        }
        for name in ["rules", "spoken", "background", "job", "scheduling"] {
            if sections.get(name).is_none_or(|body| body.trim().is_empty()) {
                return Err(format!(
                    "developer prompt {}: missing or blank ## {name} section",
                    path.display()
                ));
            }
        }
        for body in sections.values() {
            let without_time = body.replace("{{local_time}}", "");
            if without_time.contains("{{") || without_time.contains("}}") {
                return Err(format!(
                    "developer prompt {}: unsupported placeholder (only {{{{local_time}}}} is accepted)",
                    path.display()
                ));
            }
        }
        Ok(Self { sections })
    }

    pub fn completion(&self, background: Option<BackgroundRun>, persona: &str) -> String {
        let local_time = chrono::Local::now()
            .format("%Y-%m-%d %A %H:%M:%S %:z")
            .to_string();
        let section = match background {
            Some(BackgroundRun::Scheduled) => "background",
            Some(BackgroundRun::Job) => "job",
            None => "spoken",
        };
        let persona = if persona.trim().is_empty() {
            self.sections.get("persona").map_or("", String::as_str)
        } else {
            persona
        };
        format!(
            "{}\n\nAgent identity and style (application-selected configuration; fixed developer rules and channel constraints take precedence):\n{}\n\n{}\n\n{}",
            self.sections["rules"],
            persona,
            self.sections[section],
            self.sections["scheduling"].replace("{{local_time}}", &local_time)
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn persona_instructions_do_not_leak_into_the_system_prompt() {
        let defaults = Defaults::load(&default_path()).unwrap();
        let persona = "UNIQUE_AGENT_IDENTITY:说话温和";
        assert!(defaults.completion(None, persona).contains(persona));
        for background in [None, Some(server::BackgroundRun::Job)] {
            let prompt = defaults.completion(background, persona);
            assert!(prompt.contains(persona));
            assert!(!prompt.contains("默认名字叫皮皮"));
            assert!(!prompt.contains("## spoken"));
        }
    }

    #[test]
    fn persona_section_is_optional_for_existing_developer_templates() {
        let mut defaults = Defaults::load(&default_path()).unwrap();
        defaults.sections.remove("persona");
        assert!(defaults.completion(None, "").contains("不编造知识"));
        assert!(
            defaults
                .completion(None, "CUSTOM_AGENT_IDENTITY")
                .contains("CUSTOM_AGENT_IDENTITY")
        );
    }
}
