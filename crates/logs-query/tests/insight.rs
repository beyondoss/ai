//! Charts and field discovery: the counts equal the lines behind them, and every cap is said.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use logs_query::{
    AggError, AggRequest, Aggregator, Calculation, FieldCatalog, FieldType, MAX_ENTRIES,
    MAX_FIELDS, MAX_GROUPS, MAX_POINTS, MAX_VALUES, Meta, Op,
};

fn calc(op: Op, field: &str) -> Calculation {
    Calculation {
        op,
        field: (!field.is_empty()).then(|| field.to_owned()),
    }
}

fn at(time_ms: i64) -> Meta<'static> {
    Meta {
        job: "web",
        run: 1,
        stream: "stdout",
        time_ms,
    }
}

#[test]
fn by_time_and_by_field() {
    let mut agg = Aggregator::new(AggRequest {
        start_ms: 30_000,
        end_ms: 180_000,
        granularity_s: Some(60),
        calculations: vec![
            calc(Op::Count, ""),
            calc(Op::CountDistinct, "user"),
            calc(Op::Sum, "ms"),
            calc(Op::Avg, "ms"),
            calc(Op::Max, "ms"),
            calc(Op::Min, "ms"),
            calc(Op::P50, "ms"),
        ],
        breakdowns: vec!["level".to_owned()],
    })
    .unwrap();
    let info = |ms: u32, user: &str| format!(r#"{{"level":30,"ms":{ms},"user":"{user}"}}"#);
    agg.add(info(1, "out").as_bytes(), &at(29_999));
    agg.add(info(10, "a").as_bytes(), &at(30_000));
    agg.add(info(20, "a").as_bytes(), &at(59_999));
    agg.add(info(90, "b").as_bytes(), &at(59_000));
    agg.add(info(5, "c").as_bytes(), &at(120_000));
    agg.add(info(1, "out").as_bytes(), &at(180_000));
    agg.add(b"plain", &at(61_000));
    let out = agg.finish();
    assert_eq!(out.timestamps, [0, 60_000, 120_000]);
    assert_eq!(out.series.len(), 14);
    // By calculation, then by group: "" (plain) before "info".
    let values = |i: usize| out.series[i].values.clone();
    assert_eq!(out.series[0].group, [("level".to_owned(), String::new())]);
    assert_eq!(values(0), [0.0, 1.0, 0.0]);
    assert_eq!(values(1), [3.0, 0.0, 1.0]);
    assert_eq!(out.series[1].total, Some(4.0));
    assert_eq!(values(3), [2.0, 0.0, 1.0]);
    assert_eq!(values(5), [120.0, 0.0, 5.0]);
    assert_eq!(values(7), [40.0, 0.0, 5.0]);
    assert_eq!(values(9), [90.0, 0.0, 5.0]);
    assert_eq!(values(11), [10.0, 0.0, 5.0]);
    let p50 = values(13)[0];
    assert!((p50 - 20.0).abs() <= 0.2, "{p50}");
    assert_eq!(out.series[13].total, None);
    assert_eq!(out.capped, Default::default());
}

#[test]
fn percentiles_are_within_one_percent() {
    let ops = [Op::P50, Op::P75, Op::P90, Op::P95, Op::P99, Op::P999];
    let mut agg = Aggregator::new(AggRequest {
        start_ms: 0,
        end_ms: 1,
        calculations: ops.iter().map(|op| calc(*op, "v")).collect(),
        ..Default::default()
    })
    .unwrap();
    for v in -200..=1800 {
        agg.add(format!(r#"{{"v":"{v}"}}"#).as_bytes(), &at(0));
    }
    let out = agg.finish();
    for (series, want) in out
        .series
        .iter()
        .zip([800.0f64, 1300.0, 1600.0, 1700.0, 1780.0, 1798.0])
    {
        let got = series.values[0];
        assert!(
            (got - want).abs() <= want.abs() * 0.0101,
            "{got} for {want}"
        );
    }
}

#[test]
fn every_cap_is_said() {
    let req = |calculations, breakdowns: &[&str]| AggRequest {
        start_ms: 0,
        end_ms: 60_000,
        calculations,
        breakdowns: breakdowns.iter().map(|s| (*s).to_owned()).collect(),
        ..Default::default()
    };
    let mut agg = Aggregator::new(req(vec![calc(Op::CountDistinct, "id")], &[])).unwrap();
    for i in 0..MAX_ENTRIES + 5 {
        agg.add(format!(r#"{{"id":{i}}}"#).as_bytes(), &at(0));
    }
    let out = agg.finish();
    assert!(out.capped.entries);
    assert_eq!(out.series[0].values[0], MAX_ENTRIES as f64);

    // A point is a cell and a step of value: the cap is on all of them together.
    let ops = vec![calc(Op::P50, "v"), calc(Op::P99, "v")];
    let mut agg = Aggregator::new(req(ops, &["id"])).unwrap();
    let steps = MAX_POINTS / MAX_GROUPS / 2 + 10;
    for v in 0..steps {
        for i in 0..MAX_GROUPS {
            let v = 1.05_f64.powi(v as i32);
            agg.add(format!(r#"{{"id":{i},"v":{v}}}"#).as_bytes(), &at(0));
        }
    }
    let out = agg.finish();
    assert!(out.capped.entries);
    assert!(out.series.iter().all(|s| s.values[0] != 0.0));

    let mut agg = Aggregator::new(req(Vec::new(), &["id", "long"])).unwrap();
    for i in 0..MAX_GROUPS + 7 {
        let long = "x".repeat(1000);
        agg.add(
            format!(r#"{{"id":{i},"long":"{long}"}}"#).as_bytes(),
            &at(0),
        );
    }
    let out = agg.finish();
    assert_eq!(out.series.len(), MAX_GROUPS);
    assert_eq!(out.capped.lines_dropped, 7);
    assert!(out.capped.values);
    assert_eq!(out.series[0].group[1].1.len(), 256);
}

#[test]
fn bad_requests_are_refused() {
    let base = AggRequest {
        start_ms: 0,
        end_ms: 60_000,
        ..Default::default()
    };
    let refused = |r: AggRequest| Aggregator::new(r).err();
    let with = |f: &dyn Fn(&mut AggRequest)| {
        let mut r = base.clone();
        f(&mut r);
        refused(r)
    };
    assert_eq!(with(&|r| r.end_ms = 0), Some(AggError::Window));
    assert_eq!(
        with(&|r| r.granularity_s = Some(90)),
        Some(AggError::Granularity)
    );
    assert_eq!(
        with(&|r| {
            r.end_ms = 1_000_000_000_000;
            r.granularity_s = Some(60);
        }),
        Some(AggError::TooManyBuckets)
    );
    assert_eq!(
        with(&|r| r.calculations = vec![calc(Op::Sum, "")]),
        Some(AggError::FieldNeeded(Op::Sum))
    );
    assert_eq!(
        with(&|r| r.calculations = vec![calc(Op::Count, "a")]),
        Some(AggError::FieldNotTaken(Op::Count))
    );
    assert_eq!(
        with(&|r| r.calculations = vec![calc(Op::Count, ""); 9]),
        Some(AggError::TooManyCalculations)
    );
    assert_eq!(
        with(&|r| r.breakdowns = vec!["a".to_owned(); 5]),
        Some(AggError::TooManyBreakdowns)
    );
}

#[test]
fn fields_with_type_and_commonest_values() {
    let mut catalog = FieldCatalog::default();
    catalog.add(br#"{"level":40,"user":{"plan":"pro"},"tags":["a","b"],"n":1,"job":"x"}"#);
    catalog.add(br#"{"level":"warn","user":{"plan":"pro"},"n":"one","gone":null}"#);
    catalog.add(b"plain");
    let out = catalog.finish();
    let names: Vec<_> = out.fields.iter().map(|f| f.name.as_str()).collect();
    assert_eq!(names, ["level", "n", "tags", "user.plan"]);
    assert_eq!(out.fields[0].values, [("warn".to_owned(), 2)]);
    assert_eq!(out.fields[1].kind, FieldType::Mixed);
    assert_eq!(out.fields[2].count, 2);
    assert!(!out.capped && out.fields.iter().all(|f| !f.capped));

    let mut catalog = FieldCatalog::default();
    for i in 0..MAX_FIELDS.max(MAX_VALUES) + 1 {
        catalog.add(format!(r#"{{"k{i:04}":1,"a":{i}}}"#).as_bytes());
    }
    let out = catalog.finish();
    assert_eq!(out.fields.len(), MAX_FIELDS);
    assert!(out.capped);
    assert!(out.fields[0].capped);
}

/// The catalog counts what the line's map holds: a repeated key's last value, members by name (which decides
/// what gets in once a cap is near), and nothing of a line that is not an object.
#[test]
fn fields_are_counted_as_the_lines_object() {
    let mut catalog = FieldCatalog::default();
    catalog.add(br#"{"a":1,"a":2,"o":{"z":1},"o":{"y":"s"},"log":{"level":"ERR"}}"#);
    catalog.add(br#"{"b":1,"c":1e400}"#);
    catalog.add(br#"{"b":1,}"#);
    catalog.add(br#"{"e":"\u0041","e\u0041":true,"n":[-1,[2.50,{"k":null}]]}"#);
    let out = catalog.finish();
    let got: Vec<_> = out
        .fields
        .iter()
        .map(|f| (f.name.as_str(), f.count, f.values.clone()))
        .collect();
    let one = |v: &str| vec![(v.to_owned(), 1)];
    assert_eq!(
        got,
        [
            ("a", 1, one("2")),
            ("e", 1, one("A")),
            ("eA", 1, one("true")),
            ("level", 1, one("error")),
            ("log.level", 1, one("ERR")),
            ("n", 2, vec![("-1".to_owned(), 1), ("2.5".to_owned(), 1)]),
            ("o.y", 1, one("s")),
        ]
    );

    // At the cap on names it is the first by name that get in, however the line orders them.
    let mut catalog = FieldCatalog::default();
    let members: Vec<String> = (0..=MAX_FIELDS)
        .rev()
        .map(|i| format!(r#""k{i:04}":1"#))
        .collect();
    catalog.add(format!("{{{}}}", members.join(",")).as_bytes());
    let out = catalog.finish();
    assert_eq!(out.fields[0].name, "k0000");
    assert!(
        out.fields
            .iter()
            .all(|f| f.name != format!("k{MAX_FIELDS:04}"))
    );
}

/// Numbers as `serde_json` reads and writes them, a repeated key's earlier value not counted, a long value said.
#[test]
fn fields_count_what_the_full_parse_holds() {
    let mut catalog = FieldCatalog::default();
    let long = "x".repeat(200);
    catalog.add(br#"{"big":9007199254740993,"huge":18446744073709551616,"z":-0,"f":-0.0,"r":"first","r":"last"}"#);
    catalog.add(format!(r#"{{"long":"{long}"}}"#).as_bytes());
    // Past the point where repeats are dropped while the line is read.
    let many: Vec<String> = (0..5000)
        .map(|i| format!(r#""a":{i},"b{}":1"#, i % 3))
        .collect();
    catalog.add(format!("{{{}}}", many.join(",")).as_bytes());
    let out = catalog.finish();
    let got: Vec<_> = out
        .fields
        .iter()
        .map(|f| (f.name.as_str(), f.count, f.values.clone(), f.capped))
        .collect();
    let one = |name, v: &str| (name, 1, vec![(v.to_owned(), 1)], false);
    assert_eq!(
        got,
        [
            one("a", "4999"),
            one("b0", "1"),
            one("b1", "1"),
            one("b2", "1"),
            one("big", "9007199254740993"),
            one("f", "-0.0"),
            one("huge", "1.8446744073709552e+19"),
            ("long", 1, vec![], true),
            one("r", "last"),
            one("z", "-0.0"),
        ]
    );
}

/// What a long line grew is given back with it.
#[test]
fn a_long_line_leaves_no_buffer_behind() {
    let mut catalog = FieldCatalog::default();
    let elements = vec!["1"; 500_000].join(",");
    catalog.add(format!(r#"{{"a":[{elements}],"s":"{}\\n"}}"#, "y".repeat(1 << 20)).as_bytes());
    assert!(
        catalog.line_buffers() < 256 << 10,
        "{}",
        catalog.line_buffers()
    );
}

/// A chart reads only the members it names, and finds in them what a read of the whole object finds: a dotted name
/// as written or one object down, the first value in an array, a key's last value, and the words a `level` and a
/// `message` may be under. A line that is not an object is its own message.
#[test]
fn a_chart_reads_what_it_names_of_a_line() {
    let mut agg = Aggregator::new(AggRequest {
        start_ms: 0,
        end_ms: 60_000,
        breakdowns: ["user.plan", "status", "level", "message"]
            .map(str::to_owned)
            .to_vec(),
        ..AggRequest::default()
    })
    .unwrap();
    for line in [
        r#"{"user":{"plan":"pro"},"status":[[200],500],"severity":"ERR","msg":"a","skipped":{"plan":1}}"#,
        r#"{"user.plan":"free","status":1,"status":2.5,"log":{"level":40},"fields":{"message":"b"}}"#,
        r#"{"user":[{"x":1},{"plan":null},{"plan":"team"}],"status":true,"message":"\u001b[31mc"}"#,
        "plain words",
    ] {
        agg.add(line.as_bytes(), &at(1));
    }
    let groups: Vec<Vec<String>> = agg
        .finish()
        .series
        .into_iter()
        .map(|s| s.group.into_iter().map(|(_, v)| v).collect())
        .collect();
    let of = |v: [&str; 4]| v.map(str::to_owned).to_vec();
    assert_eq!(
        groups,
        [
            of(["", "", "", "plain words"]),
            of(["free", "2.5", "warn", "b"]),
            of(["pro", "200", "error", "a"]),
            of(["team", "true", "", "c"]),
        ]
    );
}

/// Values are told apart by a 64-bit hash: of the shapes programs print, as many as a chart takes, none is taken
/// for another.
#[test]
fn distinct_values_of_common_shapes_are_all_counted() {
    // A fixed scramble, for values with no order to them.
    let spread = |i: u64| {
        let x = (i + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        x ^ (x >> 29)
    };
    type Shape<'a> = (&'a str, Box<dyn Fn(u64) -> String + 'a>);
    let shapes: [Shape<'_>; 7] = [
        ("sequential ids", Box::new(|i| format!("\"user-{i:07}\""))),
        ("numbers", Box::new(|i| i.to_string())),
        (
            "uuids",
            Box::new(|i| {
                let (a, b) = (spread(i), spread(i << 32 | 7));
                format!(
                    "\"{:08x}-{:04x}-4{:03x}-8{:03x}-{:012x}\"",
                    a >> 32,
                    a & 0xffff,
                    a >> 16 & 0xfff,
                    b >> 48 & 0xfff,
                    b & 0xffff_ffff_ffff
                )
            }),
        ),
        (
            "addresses",
            Box::new(|i| format!("\"10.{}.{}.{}\"", i >> 16, i >> 8 & 255, i & 255)),
        ),
        (
            "paths with one part changing",
            Box::new(|i| format!("\"/api/v1/users/{i}/orders\"")),
        ),
        (
            "16 bytes, the first 8 differ",
            Box::new(|i| format!("\"{i:08}abcdefgh\"")),
        ),
        (
            "16 bytes, the last 8 differ",
            Box::new(|i| format!("\"abcdefgh{i:08}\"")),
        ),
    ];
    for (shape, value) in shapes {
        let mut agg = Aggregator::new(AggRequest {
            start_ms: 0,
            end_ms: 60_000,
            calculations: vec![calc(Op::CountDistinct, "id")],
            ..AggRequest::default()
        })
        .unwrap();
        for i in 0..MAX_ENTRIES as u64 {
            agg.add(format!(r#"{{"id":{}}}"#, value(i)).as_bytes(), &at(0));
        }
        let out = agg.finish();
        assert_eq!(out.series[0].values[0], MAX_ENTRIES as f64, "{shape}");
        assert!(!out.capped.entries, "{shape}");
    }
}
