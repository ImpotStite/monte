use super::{SampleRow, SampleTableCsvHandler, SignalSamplingProcess};
use std::io::{self, Write};
#[cfg(feature = "profiling")]
use std::time::Instant;

impl SampleTableCsvHandler<'_, '_> {
    pub(super) fn write_ready_rows(&mut self) -> anyhow::Result<()> {
        if let Some(writer) = self.writer.as_deref_mut() {
            self.signal_sampling.write_ready_csv(writer, false)?;
        }
        Ok(())
    }
}

impl SignalSamplingProcess {
    // Keep a buffered reference path for output-equivalence tests.
    #[cfg(test)]
    pub(crate) fn to_csv(&self) -> String {
        let mut csv = Vec::new();
        self.write_csv_header_to(&mut csv).expect("write to vector");
        for row in &self.rows {
            row.write_csv_line_to(&mut csv).expect("write to vector");
        }
        String::from_utf8(csv).expect("CSV values are UTF-8")
    }

    pub(crate) fn write_ready_csv<W: Write + ?Sized>(
        &mut self,
        writer: &mut W,
        finished: bool,
    ) -> io::Result<()> {
        #[cfg(feature = "profiling")]
        let start = self.profile.enabled().then(Instant::now);
        if !self.csv_header_written {
            self.write_csv_header_to(writer)?;
            self.csv_header_written = true;
        }
        while let Some(row) = self.rows.front() {
            if !finished && row.pending_lookaheads != 0 {
                break;
            }
            #[cfg(feature = "profiling")]
            let row_start = self.profile.enabled().then(Instant::now);
            row.write_csv_line_to(writer)?;
            // Only release a row after the writer accepted all its bytes.
            let mut row = self.rows.pop_front().expect("front row was written");
            if !finished && self.spare_rows.len() < 32 {
                row.lookahead_values.fill(0..0);
                self.spare_rows.push(row);
            }
            self.first_row_index += 1;
            #[cfg(feature = "profiling")]
            if let Some(row_start) = row_start {
                self.profile.csv_rows.record(row_start.elapsed());
            }
        }
        #[cfg(feature = "profiling")]
        if let Some(start) = start {
            self.profile.csv_total.record(start.elapsed());
        }
        Ok(())
    }

    fn write_csv_header_to<W: Write + ?Sized>(&self, writer: &mut W) -> io::Result<()> {
        for (index, column) in self.columns.iter().enumerate() {
            if index > 0 {
                writer.write_all(b",")?;
            }
            monte_post_trade::write_csv_field(writer, column)?;
        }
        writer.write_all(b"\n")
    }
}

#[cfg(test)]
#[path = "output_tests.rs"]
mod tests;

impl SampleRow {
    fn write_csv_line_to<W: Write + ?Sized>(&self, writer: &mut W) -> io::Result<()> {
        writer.write_all(&self.csv_buffer.as_bytes()[..self.prefix_len])?;
        for value in &self.lookahead_values {
            writer.write_all(b",")?;
            if !value.is_empty() {
                writer.write_all(&self.csv_buffer.as_bytes()[value.clone()])?;
            }
        }
        writer.write_all(b"\n")
    }
}
