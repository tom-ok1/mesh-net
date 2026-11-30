//! V2 of docs/adr/0019 as a check that fails (docs/adr/0031): the netns run and the
//! in-process run give the same verdict on the same scenario, profile and seed. The
//! measures may differ; a verdict that differs is an error in the in-process model
//! of a link, or a bound too tight for one of the two runs. The rows only the netns
//! run exercises ([`NETNS_ROWS`]) are not compared.

use super::checkers::{NETNS_ROWS, Verdict};
use super::expectations::word;
use super::report::Report;

/// Every row whose verdict differs between `netns`, a run of processes, and
/// `in_process`, the in-process run of the same scenario, profile and seed, each
/// naming the run, the row and both verdicts; empty when they agree. A row one of
/// the two did not judge differs too.
pub(crate) fn differences(netns: &Report, in_process: &Report) -> Vec<String> {
    let mut differences = Vec::new();
    if (&netns.scenario, &netns.profile, netns.seed)
        != (&in_process.scenario, &in_process.profile, in_process.seed)
    {
        differences.push(format!(
            "V2: {} is compared with {}",
            netns.reproduce(),
            in_process.reproduce()
        ));
        return differences;
    }
    let verdict = |report: &Report, row: &str| -> Option<Verdict> {
        report
            .rows
            .iter()
            .find(|(r, _)| *r == row)
            .map(|(_, v)| v.clone())
    };
    let text = |verdict: &Option<Verdict>| match verdict {
        None => "not judged".to_owned(),
        Some(Verdict::Unmet { why }) => format!("unmet ({why})"),
        Some(v) => word(v).to_owned(),
    };
    let mut rows: Vec<&str> = netns.rows.iter().map(|(r, _)| *r).collect();
    for (row, _) in &in_process.rows {
        if !rows.contains(row) {
            rows.push(row);
        }
    }
    for row in rows.into_iter().filter(|r| !NETNS_ROWS.contains(r)) {
        let (a, b) = (verdict(netns, row), verdict(in_process, row));
        let same = match (&a, &b) {
            (Some(x), Some(y)) => word(x) == word(y),
            _ => false,
        };
        if !same {
            differences.push(format!(
                "V2: {}: {row} is {} in the run of processes and {} in the in-process run",
                netns.reproduce(),
                text(&a),
                text(&b)
            ));
        }
    }
    differences
}

#[cfg(test)]
mod tests {
    use super::*;

    fn report(rows: Vec<(&'static str, Verdict)>) -> Report {
        Report {
            scenario: "nominal".into(),
            profile: "clear".into(),
            seed: 1,
            rows,
            measures: vec![("N2", Some(1_500))],
        }
    }

    fn unmet(why: &str) -> Verdict {
        Verdict::Unmet { why: why.into() }
    }

    #[test]
    fn the_same_verdicts_with_other_measures_and_other_reasons_agree() {
        let netns = report(vec![
            ("N1", Verdict::Met),
            ("E6", Verdict::NotExercised),
            ("T6", unmet("n1 at 40 s")),
        ]);
        let mut in_process = report(vec![
            ("N1", Verdict::Met),
            ("E6", Verdict::NotExercised),
            ("T6", unmet("n1 at 41 s")),
        ]);
        in_process.measures = vec![("N2", Some(2_499))];
        assert_eq!(differences(&netns, &in_process), Vec::<String>::new());
    }

    #[test]
    fn a_verdict_that_differs_either_way_is_named_with_both() {
        let netns = report(vec![
            ("N1", Verdict::Met),
            ("N2", unmet("6000 ms")),
            ("E4", Verdict::NotExercised),
        ]);
        let in_process = report(vec![
            ("N1", Verdict::Met),
            ("N2", Verdict::Met),
            ("E4", Verdict::Met),
        ]);
        let found = differences(&netns, &in_process);
        assert_eq!(found.len(), 2, "{found:?}");
        assert!(found[0].contains("N2 is unmet (6000 ms) in the run of processes and met"));
        assert!(found[1].contains("E4 is not-exercised in the run of processes and met"));
        assert!(found[0].contains("scenario nominal on profile clear with seed 1"));
    }

    #[test]
    fn the_rows_only_the_netns_run_exercises_are_not_compared() {
        let netns = report(vec![
            ("N1", Verdict::Met),
            ("N6", Verdict::Met),
            ("L7", unmet("slow")),
        ]);
        let in_process = report(vec![
            ("N1", Verdict::Met),
            ("N6", Verdict::NotExercised),
            ("L7", Verdict::NotExercised),
        ]);
        assert_eq!(differences(&netns, &in_process), Vec::<String>::new());
    }

    #[test]
    fn a_row_one_run_did_not_judge_and_another_run_differ() {
        let netns = report(vec![("N1", Verdict::Met), ("E1", Verdict::Met)]);
        let in_process = report(vec![("N1", Verdict::Met)]);
        let found = differences(&netns, &in_process);
        assert_eq!(found.len(), 1);
        assert!(found[0].contains("E1 is met in the run of processes and not judged"));
        let mut other = report(vec![("N1", Verdict::Met)]);
        other.seed = 2;
        assert!(differences(&netns, &other)[0].contains("is compared with"));
    }
}
