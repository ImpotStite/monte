use super::{CsvCells, RowCells, SampleRow, SampleTableHandler, SignalSamplingProcess};
use crate::sample_output::TypedCells;
use monte_signals::ValueType;
use std::io::{self, Write};
#[cfg(feature = "profiling")]
use std::time::Instant;

/// Where rows go once their lookaheads resolve. Any writer takes CSV.
pub(crate) trait SampleSink {
    /// Called once, before the first row. `columns` starts with `timestamp`.
    fn write_header(&mut self, columns: &[String], types: &[ValueType]) -> io::Result<()>;
    fn write_row(&mut self, row: &SampleRow) -> io::Result<()>;
}

impl<W: Write + ?Sized> SampleSink for W {
    fn write_header(&mut self, columns: &[String], _types: &[ValueType]) -> io::Result<()> {
        for (index, column) in columns.iter().enumerate() {
            if index > 0 {
                self.write_all(b",")?;
            }
            monte_post_trade::write_csv_field(self, column)?;
        }
        self.write_all(b"\n")
    }

    fn write_row(&mut self, row: &SampleRow) -> io::Result<()> {
        match &row.cells {
            RowCells::Csv(cells) => cells.write_line_to(self),
            RowCells::Typed(_) => Err(wrong_format()),
        }
    }
}

impl SampleRow {
    /// The cells of an `npy` row.
    pub(crate) fn typed(&self) -> io::Result<&TypedCells> {
        match &self.cells {
            RowCells::Typed(cells) => Ok(cells),
            RowCells::Csv(_) => Err(wrong_format()),
        }
    }
}

fn wrong_format() -> io::Error {
    io::Error::other("sampled rows are not in the output's format")
}

impl SampleTableHandler<'_, '_> {
    pub(super) fn write_ready_rows(&mut self) -> anyhow::Result<()> {
        if let Some(writer) = self.writer.as_deref_mut() {
            self.signal_sampling.write_ready(writer, false)?;
        }
        Ok(())
    }
}

impl SignalSamplingProcess {
    // Keep a buffered reference path for output-equivalence tests.
    #[cfg(test)]
    pub(crate) fn to_csv(&self) -> String {
        let mut csv = Vec::new();
        csv.write_header(&self.columns, &self.column_types)
            .expect("write to vector");
        for row in &self.rows {
            csv.write_row(row).expect("write to vector");
        }
        String::from_utf8(csv).expect("CSV values are UTF-8")
    }

    pub(crate) fn write_ready<S: SampleSink + ?Sized>(
        &mut self,
        writer: &mut S,
        finished: bool,
    ) -> io::Result<()> {
        #[cfg(feature = "profiling")]
        let start = self.profile.enabled().then(Instant::now);
        if let Some(error) = &self.cell_error {
            return Err(io::Error::other(error.clone()));
        }
        if !self.header_written {
            writer.write_header(&self.columns, &self.column_types)?;
            self.header_written = true;
        }
        while let Some(row) = self.rows.front() {
            if !finished && row.pending_lookaheads != 0 {
                break;
            }
            #[cfg(feature = "profiling")]
            let row_start = self.profile.enabled().then(Instant::now);
            writer.write_row(row)?;
            // Only release a row after the writer accepted all its bytes.
            let mut row = self.rows.pop_front().expect("front row was written");
            if !finished && self.spare_rows.len() < 32 {
                if let RowCells::Csv(cells) = &mut row.cells {
                    cells.lookahead_values.fill(0..0);
                }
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
}

#[cfg(test)]
#[path = "output_tests.rs"]
mod tests;

impl CsvCells {
    fn write_line_to<W: Write + ?Sized>(&self, writer: &mut W) -> io::Result<()> {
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
