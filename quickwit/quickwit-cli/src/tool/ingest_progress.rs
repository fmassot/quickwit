// Copyright 2021-Present Datadog, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Terminal progress display and throughput calculation for `quickwit tool local-ingest`.

use std::collections::VecDeque;
use std::io::{Stdout, Write};
use std::time::{Duration, Instant};
use std::{fmt, io};

use colored::{ColoredString, Colorize};
use humantime::format_duration;
use quickwit_indexing::models::IndexingStatistics;
use thousands::Separable;

use crate::THROUGHPUT_WINDOW_SIZE;

pub(super) fn add_indexing_statistics(
    total: &mut IndexingStatistics,
    statistics: &IndexingStatistics,
) {
    total.num_docs += statistics.num_docs;
    total.num_invalid_docs += statistics.num_invalid_docs;
    total.num_local_splits += statistics.num_local_splits;
    total.num_staged_splits += statistics.num_staged_splits;
    total.num_uploaded_splits += statistics.num_uploaded_splits;
    total.num_published_splits += statistics.num_published_splits;
    total.num_empty_splits += statistics.num_empty_splits;
    total.total_bytes_processed += statistics.total_bytes_processed;
    total.total_size_splits += statistics.total_size_splits;
}

pub(super) fn display_statistics(
    stdout: &mut Stdout,
    throughput_calculator: &mut ThroughputCalculator,
    statistics: &IndexingStatistics,
) -> anyhow::Result<()> {
    let elapsed_duration = time::Duration::try_from(throughput_calculator.elapsed_time())?;
    let elapsed_time = format!(
        "{:02}:{:02}:{:02}",
        elapsed_duration.whole_hours(),
        elapsed_duration.whole_minutes() % 60,
        elapsed_duration.whole_seconds() % 60
    );
    let throughput_mb_s = throughput_calculator.calculate(statistics.total_bytes_processed);
    let mut printer = Printer { stdout };
    printer.print_header("Num docs")?;
    printer.print_value(format_args!("{:>7}", statistics.num_docs))?;
    printer.print_header("Parse errs")?;
    printer.print_value(format_args!("{:>5}", statistics.num_invalid_docs))?;
    printer.print_header("PublSplits")?;
    printer.print_value(format_args!("{:>3}", statistics.num_published_splits))?;
    printer.print_header("Input size")?;
    printer.print_value(format_args!(
        "{:>5}MB",
        statistics.total_bytes_processed / 1_000_000
    ))?;
    printer.print_header("Thrghput")?;
    printer.print_value(format_args!("{throughput_mb_s:>5.2}MB/s"))?;
    printer.print_header("Time")?;
    printer.print_value(format_args!("{elapsed_time}\n"))?;
    printer.flush()?;
    Ok(())
}

pub(super) fn print_final_report(statistics: &IndexingStatistics, elapsed: Duration) {
    println!();
    let secs = Duration::from_secs(elapsed.as_secs());
    if statistics.num_invalid_docs == 0 {
        println!(
            "Indexed {} documents in {}.",
            statistics.num_docs.separate_with_commas(),
            format_duration(secs)
        );
    } else {
        let num_indexed_docs =
            (statistics.num_docs - statistics.num_invalid_docs).separate_with_commas();
        let error_rate = (statistics.num_invalid_docs as f64 / statistics.num_docs as f64) * 100.0;
        println!(
            "Indexed {} out of {} documents in {}. Failed to index {} document(s). {}\n",
            num_indexed_docs,
            statistics.num_docs.separate_with_commas(),
            format_duration(secs),
            statistics.num_invalid_docs.separate_with_commas(),
            colorize_error_rate(error_rate),
        );
    }
}

fn colorize_error_rate(error_rate: f64) -> ColoredString {
    let error_rate_message = format!("({error_rate:.1}% error rate)");
    if error_rate < 1.0 {
        error_rate_message.yellow()
    } else if error_rate < 5.0 {
        error_rate_message.truecolor(255, 181, 46)
    } else {
        error_rate_message.red()
    }
}

struct Printer<'a> {
    stdout: &'a mut Stdout,
}

impl Printer<'_> {
    fn print_header(&mut self, header: &str) -> io::Result<()> {
        write!(&mut self.stdout, " {}", header.bright_blue())?;
        Ok(())
    }

    fn print_value(&mut self, fmt_args: fmt::Arguments) -> io::Result<()> {
        write!(&mut self.stdout, " {fmt_args}")
    }

    fn flush(&mut self) -> io::Result<()> {
        self.stdout.flush()
    }
}

pub(super) struct ThroughputCalculator {
    processed_bytes_values: VecDeque<(Instant, u64)>,
    start_time: Instant,
}

impl ThroughputCalculator {
    pub fn new(start_time: Instant) -> Self {
        let processed_bytes_values: VecDeque<(Instant, u64)> = (0..THROUGHPUT_WINDOW_SIZE)
            .map(|_| (start_time, 0u64))
            .collect();
        Self {
            processed_bytes_values,
            start_time,
        }
    }

    pub fn calculate(&mut self, current_processed_bytes: u64) -> f64 {
        self.processed_bytes_values.pop_front();
        let current_instant = Instant::now();
        let (first_instant, first_processed_bytes) = *self.processed_bytes_values.front().unwrap();
        let elapsed_time = (current_instant - first_instant).as_millis() as f64 / 1_000f64;
        self.processed_bytes_values
            .push_back((current_instant, current_processed_bytes));
        (current_processed_bytes - first_processed_bytes) as f64
            / 1_000_000f64
            / elapsed_time.max(1f64)
    }

    pub fn elapsed_time(&self) -> Duration {
        self.start_time.elapsed()
    }
}
