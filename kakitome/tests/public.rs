use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};

const DENIED: [&str; 12] = [
    "10c979c156388867b5ad2cb06f26cd0c44144c591c3abf4f18c9c622a5f00818",
    "b46027b5464008dd28e9e4cd0959c5c9ede86f78ed5e30dee5585813caaf2cbd",
    "aaf760aef5056ebb47f150f1131622cbab979b65e26fd0492b6f740568977f46",
    "7176780d4ade1ed1c43edca5ff26325facd0bdeff16e78b7b144f5469067f08c",
    "e922d56e6e1a3cf2834e98bd26d6ac4f5159e3b0bd672f32d8e4c2ff8ffb6a2a",
    "8e8a8bacf757d1b55e9700c8238aa49b1ff49740ebce7de09fa225d8364262fc",
    "cf819caee067aae1ca0453c269789d7ebd0bcb79a2a8f8e44838e38a44ed0b41",
    "656d2858136c1c4ac69744c637c7450de43c4854fdcdcfb1a0f8e186270ca3f6",
    "5d0ef795b2ef4f66eb4033d5e8265fb2c069ffacc839a1186f437a2d9732a7d0",
    "e18d0f48c6c3561337355ec5081d155c190741b3dd750a9eff50ea966ca03bab",
    "9c3fc7c5fec1803afdb49697f40c2ddc57dd69f1ecaac2ba2a52c3e8e2245c0c",
    "9aa1a1be5148b9e00fac93f21b8f1aba5fbb1249382a4c78e8788364b65161da",
];

const SOURCE_LIKE: [&str; 11] = ["rs", "md", "toml", "nix", "lisp", "yml", "yaml", "json", "lock", "tpl", "txt"];
const SKIPPED_DIRS: [&str; 4] = ["target", ".git", "node_modules", ".direnv"];
const GENERATED_FILES: [&str; 1] = ["Cargo.build-spec.json"];
const WINDOW_MIN: usize = 4;
const WINDOW_MAX: usize = 32;

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap().to_path_buf()
}

fn name(p: &Path) -> &str {
    p.file_name().and_then(|n| n.to_str()).unwrap_or_default()
}

fn walk(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_symlink() {
            continue;
        }
        if path.is_dir() {
            if !SKIPPED_DIRS.contains(&name(&path)) && !name(&path).starts_with("mutants.out") {
                walk(&path, out);
            }
        } else if !GENERATED_FILES.contains(&name(&path)) {
            let text_like = match path.extension().and_then(|e| e.to_str()) {
                Some(ext) => SOURCE_LIKE.contains(&ext),
                None => true,
            };
            if text_like {
                out.push(path);
            }
        }
    }
}

fn shipped() -> Vec<PathBuf> {
    let mut v = Vec::new();
    walk(&root(), &mut v);
    v.sort();
    v
}

fn denied_in(token: &str, denied: &HashSet<&str>) -> Option<String> {
    let hit = |t: &str| denied.contains(blake3::hash(t.as_bytes()).to_hex().as_str());
    if hit(token) {
        return Some(token.to_owned());
    }
    let longest = WINDOW_MAX.min(token.len().saturating_sub(1));
    for len in WINDOW_MIN..=longest {
        for start in 0..=token.len() - len {
            let w = &token[start..start + len];
            if hit(w) {
                return Some(w.to_owned());
            }
        }
    }
    None
}

#[test]
fn the_walk_reaches_the_whole_workspace() {
    let r = root();
    let rel: Vec<String> = shipped()
        .iter()
        .map(|f| f.strip_prefix(&r).unwrap().display().to_string())
        .collect();
    for must in [
        "Cargo.toml",
        "Cargo.lock",
        "Cargo.gen.lock",
        "flake.nix",
        "README.md",
        "LICENSE",
        ".gitignore",
        "kakitome/src/lib.rs",
        "kakitome-load/src/run.rs",
        "kakitome-receive/src/lib.rs",
        "kakitome-verify/src/sources.rs",
        "examples/verify.yaml",
        "kakitome/tests/public.rs",
    ] {
        assert!(rel.iter().any(|x| x == must), "walk missed {must}");
    }
    assert!(rel.iter().all(|x| !x.starts_with("target/")));
}

#[test]
fn no_shipped_file_names_an_estate() {
    let denied: HashSet<&str> = DENIED.iter().copied().collect();
    let mut hits = Vec::new();
    for f in shipped() {
        let text = fs::read_to_string(&f).unwrap();
        let tokens: HashSet<String> = text
            .split(|c: char| !c.is_ascii_alphanumeric())
            .filter(|t| !t.is_empty())
            .map(str::to_ascii_lowercase)
            .collect();
        for t in tokens {
            if let Some(m) = denied_in(&t, &denied) {
                hits.push(format!("{}: `{t}` carries `{m}`", f.display()));
            }
        }
    }
    hits.sort();
    assert!(hits.is_empty(), "{}", hits.join("\n"));
}

#[test]
fn no_shipped_file_carries_an_email_address() {
    let mut hits = Vec::new();
    for f in shipped() {
        let text = fs::read_to_string(&f).unwrap();
        for word in text.split(|c: char| c.is_whitespace() || "<>()[]{}\"',;`".contains(c)) {
            if let Some((user, host)) = word.split_once('@') {
                let user_ok = !user.is_empty() && user.chars().all(|c| c.is_ascii_alphanumeric() || "._-+".contains(c));
                let host_ok = host.contains('.') && host.chars().all(|c| c.is_ascii_alphanumeric() || ".-".contains(c)) && host.chars().last().is_some_and(|c| c.is_ascii_alphabetic());
                if user_ok && host_ok {
                    hits.push(format!("{}: {word}", f.display()));
                }
            }
        }
    }
    assert!(hits.is_empty(), "{}", hits.join("\n"));
}

#[test]
fn the_matcher_can_say_no() {
    let s = blake3::hash(b"zzsentinel").to_hex();
    let denied: HashSet<&str> = [s.as_str()].into_iter().collect();
    for hit in ["zzsentinel", "corpzzsentinellabs"] {
        assert_eq!(denied_in(hit, &denied).as_deref(), Some("zzsentinel"));
    }
    for miss in ["zzsentine", "sentinel", ""] {
        assert!(denied_in(miss, &denied).is_none());
    }
    let distinct: HashSet<&str> = DENIED.iter().copied().collect();
    assert_eq!(distinct.len(), DENIED.len());
    for neutral in ["kakitome", "receiver", "splunk", "clickhouse", "nats", "ledger"] {
        assert!(denied_in(neutral, &distinct).is_none(), "{neutral}");
    }
}
