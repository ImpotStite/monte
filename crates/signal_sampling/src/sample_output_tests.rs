use super::*;
use monte_signals::SignalRegistry;
use serde_json::json;

fn temp_dir(label: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "monte-sample-output-{label}-{}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&dir);
    dir
}

fn spec(format: &str, attr: &str) -> String {
    json!({
        "start_ts": "2026-06-29T01:00:00Z", "end_ts": "2026-06-29T01:01:00Z",
        "feeds": [{"instrument": "KURU1.MONUSDC"}],
        "signals": [
            {"id": "BookField:bid", "type": "BookField", "instrument": "KURU1.MONUSDC",
             "side": "bid", "field": "price", "level": 0},
            {"id": "BlockchainAttr:a", "type": "BlockchainAttr", "instrument": "KURU1.MONUSDC",
             "attr": attr},
            {"id": "Now:n", "type": "Now"}
        ],
        "output_signals": ["Now:n", "BlockchainAttr:a", "BookField:bid"],
        "samplers": [
            {"id": "ClockSampler:s", "type": "ClockSampler", "interval_ms": 1000},
            {"id": "TradeSampler:t", "type": "TradeSampler", "instrument": "KURU1.MONUSDC"}
        ],
        "lookaheads": [
            {"id": "TimeLookahead:10", "type": "TimeLookahead", "signal": "BookField:bid", "seconds": 10},
            {"id": "TradeCountLookahead:2", "type": "TradeCountLookahead", "signal": "BookField:bid",
             "instrument": "KURU1.MONUSDC", "length": 2},
            {"id": "TimeLookahead:attr", "type": "TimeLookahead", "signal": "BlockchainAttr:a", "seconds": 5}
        ],
        "output_format": format
    })
    .to_string()
}

fn run(args: &[&str]) -> Result<()> {
    let market_data =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/market_data");
    let args = args
        .iter()
        .copied()
        .chain(["--market-data-root", market_data.to_str().unwrap()])
        .map(str::to_owned);
    crate::run_cli(args, &SignalRegistry::with_builtins())
}

/// Checks the header NumPy reads and returns the array's data.
fn read_npy(path: &Path, descr: &str, shape: &str) -> Vec<u8> {
    let bytes = fs::read(path).unwrap();
    assert_eq!(&bytes[..10], b"\x93NUMPY\x01\x00\x76\x00");
    let dict = std::str::from_utf8(&bytes[10..128]).unwrap();
    assert!(dict.ends_with('\n'));
    assert_eq!(
        dict.trim_end(),
        format!("{{'descr': '{descr}', 'fortran_order': False, 'shape': {shape}, }}")
    );
    bytes[128..].to_vec()
}

fn cells(bytes: &[u8]) -> Vec<[u8; 8]> {
    let (cells, rest) = bytes.as_chunks::<8>();
    assert!(rest.is_empty());
    cells.to_vec()
}

#[test]
fn npy_output_holds_the_csv_cells() {
    for attr in ["BlockNumber", "TransactionHash"] {
        assert_npy_holds_the_csv_cells(attr);
    }
}

fn assert_npy_holds_the_csv_cells(attr: &str) {
    let dir = temp_dir(attr);
    fs::create_dir_all(&dir).unwrap();
    let (spec_path, csv_path, npy_path) =
        (dir.join("spec.json"), dir.join("out.csv"), dir.join("npy"));
    let [spec_arg, csv_arg, npy_arg] =
        [&spec_path, &csv_path, &npy_path].map(|path| path.to_str().unwrap());
    // The first npy run has other column types, so its files must be replaced.
    for spec_attr in ["TransactionHash", attr] {
        fs::write(&spec_path, spec("csv", spec_attr)).unwrap();
        // The flag overrides the spec.
        run(&[
            "--spec",
            spec_arg,
            "--output-path",
            npy_arg,
            "--format",
            "npy",
        ])
        .unwrap();
    }
    run(&["--spec", spec_arg, "--output-path", csv_arg]).unwrap();

    let csv = fs::read_to_string(&csv_path).unwrap();
    let mut lines = csv.lines();
    let header: Vec<_> = lines.next().unwrap().split(',').collect();
    let columns: Vec<serde_json::Value> =
        serde_json::from_slice(&fs::read(npy_path.join(NAMES_FILENAME)).unwrap()).unwrap();
    let names: Vec<_> = columns
        .iter()
        .map(|c| c["name"].as_str().unwrap())
        .collect();
    let types: Vec<_> = columns
        .iter()
        .map(|c| c["type"].as_str().unwrap())
        .collect();
    assert_eq!(names, header[1..]);
    let attr_type = if attr == "BlockNumber" {
        "integer"
    } else {
        "text"
    };
    assert_eq!(
        types,
        [
            "number", "number", "integer", attr_type, "number", "number", "number", attr_type
        ]
    );
    let count = |kind| types.iter().filter(|t| **t == kind).count();
    let (integers, text) = (count("integer"), count("text"));
    let width = types.len() - text;

    let rows: Vec<Vec<_>> = lines.map(|line| line.split(',').collect()).collect();
    assert!(rows.len() > 60);
    let read = |name: &str, descr, shape: String| read_npy(&npy_path.join(name), descr, &shape);
    let matrix = |width| format!("({}, {width})", rows.len());
    let ts = cells(&read(
        TIMESTAMPS_FILENAME,
        "<u8",
        format!("({},)", rows.len()),
    ));
    let mut values = cells(&read(VALUES_FILENAME, "<f8", matrix(width))).into_iter();
    let mut exact = cells(&read(INTEGERS_FILENAME, "<i8", matrix(integers))).into_iter();
    let (mut indices, strings) = if text > 0 {
        let [indices, offsets, bytes] = TEXT_FILENAMES;
        let indices = cells(&read(indices, "<i8", matrix(text)));
        let max = indices
            .iter()
            .map(|i| i64::from_le_bytes(*i))
            .max()
            .unwrap();
        let offsets = cells(&read(offsets, "<u8", format!("({},)", max + 2)));
        let ends: Vec<_> = offsets
            .iter()
            .map(|o| u64::from_le_bytes(*o) as usize)
            .collect();
        let bytes = read(bytes, "|u1", format!("({},)", ends.last().unwrap()));
        let strings: Vec<_> = ends
            .windows(2)
            .map(|w| String::from_utf8(bytes[w[0]..w[1]].to_vec()).unwrap())
            .collect();
        // A repeated string is stored once.
        assert!(strings.len() < indices.len());
        (indices.into_iter(), strings)
    } else {
        (Vec::new().into_iter(), Vec::new())
    };
    let (mut blanks, mut filled) = (0, 0);
    for (row, ts) in rows.iter().zip(&ts) {
        assert_eq!(row[0], u64::from_le_bytes(*ts).to_string());
        for (cell, kind) in row[1..].iter().zip(&types) {
            let text = if *kind == "text" {
                let index = i64::from_le_bytes(indices.next().unwrap());
                usize::try_from(index)
                    .ok()
                    .map(|index| strings[index].clone())
            } else {
                let value = f64::from_le_bytes(values.next().unwrap());
                let number = crate::formatting::format_signal_value(&SignalValue::Number(value));
                if *kind == "integer" {
                    let exact = i64::from_le_bytes(exact.next().unwrap());
                    if !value.is_nan() {
                        assert_eq!(value, exact as f64);
                    }
                    (!value.is_nan()).then(|| exact.to_string())
                } else {
                    (!value.is_nan()).then_some(number)
                }
            };
            blanks += usize::from(text.is_none());
            filled += usize::from(text.is_some());
            assert_eq!(text.unwrap_or_default(), **cell);
        }
    }
    assert!(blanks > 0 && filled > 0);
    assert!(values.next().is_none() && exact.next().is_none() && indices.next().is_none());
    // No temporary files, and none left from the first run's column types.
    let expected = 4 + if text > 0 { 3 } else { 0 };
    assert_eq!(fs::read_dir(&npy_path).unwrap().count(), expected);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn shared_replay_writes_each_spec_in_its_own_format() {
    let dir = temp_dir("shared");
    fs::create_dir_all(&dir).unwrap();
    let path = |name: &str| dir.join(name).to_str().unwrap().to_owned();
    fs::write(dir.join("csv.json"), spec("csv", "BlockNumber")).unwrap();
    fs::write(dir.join("npy.json"), spec("npy", "BlockNumber")).unwrap();
    let (csv_spec, npy_spec) = (path("csv.json"), path("npy.json"));
    run(&["--spec", &npy_spec, "--output-path", &path("alone")]).unwrap();
    run(&[
        "--spec",
        &csv_spec,
        "--output-path",
        &path("a.csv"),
        "--also-sample",
        &npy_spec,
        &path("b"),
    ])
    .unwrap();
    assert!(dir.join("a.csv").is_file());
    for name in [TIMESTAMPS_FILENAME, VALUES_FILENAME, NAMES_FILENAME] {
        assert_eq!(
            fs::read(dir.join("alone").join(name)).unwrap(),
            fs::read(dir.join("b").join(name)).unwrap(),
            "{name}"
        );
    }
    // Even a numeric run owns optional files because it removes stale arrays.
    let mut numeric: serde_json::Value = serde_json::from_str(&spec("npy", "BlockNumber")).unwrap();
    numeric["output_signals"] = json!(["BookField:bid"]);
    numeric["lookaheads"] = json!([]);
    fs::write(&npy_spec, numeric.to_string()).unwrap();
    for name in [INTEGERS_FILENAME].into_iter().chain(TEXT_FILENAMES) {
        let csv = dir.join("b").join(name);
        fs::write(&csv, "original").unwrap();
        let error = run(&[
            "--spec",
            &csv_spec,
            "--output-path",
            csv.to_str().unwrap(),
            "--also-sample",
            &npy_spec,
            &path("b"),
        ])
        .unwrap_err();
        assert!(error.to_string().contains("duplicate"), "{error:#}");
        assert_eq!(fs::read_to_string(csv).unwrap(), "original");
    }
    // --format applies to every spec, and one directory cannot hold two outputs.
    run(&[
        "--spec",
        &csv_spec,
        "--output-path",
        &path("c"),
        "--format",
        "npy",
        "--also-sample",
        &csv_spec,
        &path("d"),
    ])
    .unwrap();
    assert!(dir.join("c").join(NAMES_FILENAME).is_file());
    assert!(dir.join("d").join(NAMES_FILENAME).is_file());
    let error = run(&[
        "--spec",
        &npy_spec,
        "--output-path",
        &path("e"),
        "--also-sample",
        &npy_spec,
        &path("e"),
    ])
    .unwrap_err();
    assert!(error.to_string().contains("duplicate"), "{error:#}");
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn cells_are_exact_or_refused() {
    let types = [ValueType::Number, ValueType::Text, ValueType::Integer];
    let slots = ColumnSlot::assign(&types);
    let set = |column: usize, value: SignalValue, is_valid| {
        let mut cells = TypedCells::default();
        cells.reset(7, &slots);
        let result = cells.set(slots[column], Some(&SignalSnapshot { value, is_valid }));
        result.map(|()| cells)
    };
    let exact = 1_582.259_999_999_999_8;
    let number = set(0, SignalValue::Number(exact), true).unwrap();
    assert_eq!(number.values[0], exact);
    assert!(number.values[1].is_nan());
    assert!(set(0, SignalValue::Number(exact), false).unwrap().values[0].is_nan());
    // A nanosecond clock reading, as Now publishes, rounds only in the f64.
    let now = 1_792_421_221_000_000_123;
    let integer = set(2, SignalValue::Integer(i128::from(now)), true).unwrap();
    assert_eq!((integer.values[1], integer.integers[0]), (now as f64, now));
    let text = set(1, SignalValue::Text("0xab".to_owned()), true).unwrap();
    assert_eq!(text.text, [Some("0xab".to_owned())]);

    assert!(set(2, SignalValue::Integer(i128::MAX), true).is_err());
    for (column, value) in [
        (0, SignalValue::Text("0xab".to_owned())),
        (0, SignalValue::Integer(1)),
        (1, SignalValue::Number(1.0)),
        (2, SignalValue::Number(1.0)),
    ] {
        let error = set(column, value, true).err().unwrap();
        assert!(error.contains("value_type"), "{error}");
    }
}
