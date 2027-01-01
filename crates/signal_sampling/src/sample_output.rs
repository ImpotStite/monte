//! Where a sampling run writes its rows: one CSV file, or a directory of
//! NumPy arrays that Python loads without parsing text.

use crate::cli::{OutputBatch, TempFileGuard, create_output_parent};
use crate::process::{SampleRow, SampleSink};
use anyhow::{Context, Result, bail};
use monte_config::SignalSamplingConfig;
use monte_core::Timestamp;
use monte_signals::{SignalSnapshot, SignalValue, ValueType};
use std::{
    fs::{self, File},
    io::{self, BufWriter, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
};

const WRITE_BUFFER_BYTES: usize = 1024 * 1024;

pub(crate) const TIMESTAMPS_FILENAME: &str = "ts.npy";
pub(crate) const VALUES_FILENAME: &str = "columns.npy";
pub(crate) const INTEGERS_FILENAME: &str = "integers.npy";
pub(crate) const TEXT_FILENAMES: [&str; 3] = ["text.npy", "text_offsets.npy", "text_bytes.npy"];
pub(crate) const NAMES_FILENAME: &str = "columns.json";

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum OutputFormat {
    #[default]
    Csv,
    Npy,
}

impl OutputFormat {
    pub(crate) fn from_config(config: &SignalSamplingConfig) -> Result<Self> {
        match config.output_format.as_deref() {
            None | Some("csv") => Ok(Self::Csv),
            Some("npy") => Ok(Self::Npy),
            Some(other) => bail!("signal sampling supports csv and npy output, got {other}"),
        }
    }
}

/// A run's output, written to temporary files until [`Self::persist`].
pub(crate) enum SampleOutput {
    Csv {
        writer: BufWriter<File>,
        guard: TempFileGuard,
        path: PathBuf,
    },
    Npy(NpyOutput),
}

impl SampleOutput {
    /// Creates the directories `path` needs: for `npy`, `path` itself.
    pub(crate) fn create_directory(path: &Path, format: OutputFormat) -> Result<()> {
        match format {
            OutputFormat::Csv => create_output_parent(path),
            OutputFormat::Npy => fs::create_dir_all(path).with_context(|| {
                format!("failed to create npy output directory {}", path.display())
            }),
        }
    }

    pub(crate) fn create(
        path: &Path,
        format: OutputFormat,
        batch: &OutputBatch,
    ) -> io::Result<Self> {
        Ok(match format {
            OutputFormat::Csv => {
                let (file, guard) = batch.create(path)?;
                Self::Csv {
                    writer: BufWriter::with_capacity(WRITE_BUFFER_BYTES, file),
                    guard,
                    path: path.to_owned(),
                }
            }
            OutputFormat::Npy => Self::Npy(NpyOutput::create(path, batch)?),
        })
    }

    pub(crate) fn path(&self) -> &Path {
        match self {
            Self::Csv { path, .. } => path,
            Self::Npy(output) => &output.directory,
        }
    }

    pub(crate) fn sink(&mut self) -> &mut dyn SampleSink {
        match self {
            Self::Csv { writer, .. } => writer,
            Self::Npy(output) => output,
        }
    }

    /// Completes the temporary files. Call once, after the last row.
    pub(crate) fn finish(&mut self) -> Result<()> {
        match self {
            Self::Csv { writer, .. } => writer.flush(),
            Self::Npy(output) => output.finish(),
        }
        .with_context(|| format!("failed to write {}", self.path().display()))
    }

    /// Moves the finished files into place.
    pub(crate) fn persist(self) -> Result<()> {
        match self {
            Self::Csv {
                writer,
                guard,
                path,
            } => {
                drop(writer);
                guard.persist(&path)
            }
            Self::Npy(output) => output.persist(),
        }
    }
}

/// A directory of arrays, one row per sample, holding each column by its
/// Signal's [`ValueType`]:
///
/// - `ts.npy`: `u64` timestamps.
/// - `columns.npy`: an `f64` matrix of the number and integer columns, NaN
///   where blank.
/// - `integers.npy`: an `i64` matrix of the integer columns, exact where the
///   `f64` matrix rounds, 0 where blank.
/// - `text.npy`: an `i64` matrix of the text columns, each cell an index into
///   the strings, -1 where blank. String `i` is the UTF-8 bytes of
///   `text_bytes.npy` from `text_offsets.npy[i]` to `[i + 1]`.
/// - `columns.json`: every column's name and type, in the CSV's order.
///
/// The integer and text files exist only when a column needs them.
pub(crate) struct NpyOutput {
    directory: PathBuf,
    // Reserve even optional filenames until the batch has checked every
    // destination. Publishing removes stale files even when we omit them.
    optional: Option<[PendingFile; 4]>,
    timestamps: NpyFile,
    values: NpyFile,
    integers: Option<NpyFile>,
    text: Option<TextFiles>,
    names: (File, TempFileGuard),
    rows: u64,
    /// Columns in the `f64`, integer and text matrices.
    widths: [usize; 3],
}

type PendingFile = (File, TempFileGuard);

struct TextFiles {
    indices: NpyFile,
    offsets: NpyFile,
    bytes: NpyFile,
    strings: i64,
    byte_count: u64,
    /// Each column's last string and its index. Most cells repeat the row
    /// above, and keeping only one string per column bounds the memory.
    last: Vec<Option<(String, i64)>>,
}

impl NpyOutput {
    fn create(directory: &Path, batch: &OutputBatch) -> io::Result<Self> {
        Ok(Self {
            directory: directory.to_owned(),
            optional: Some([
                batch.create(&directory.join(INTEGERS_FILENAME))?,
                batch.create(&directory.join(TEXT_FILENAMES[0]))?,
                batch.create(&directory.join(TEXT_FILENAMES[1]))?,
                batch.create(&directory.join(TEXT_FILENAMES[2]))?,
            ]),
            timestamps: NpyFile::new(batch.create(&directory.join(TIMESTAMPS_FILENAME))?)?,
            values: NpyFile::new(batch.create(&directory.join(VALUES_FILENAME))?)?,
            integers: None,
            text: None,
            names: batch.create(&directory.join(NAMES_FILENAME))?,
            rows: 0,
            widths: [0; 3],
        })
    }

    fn finish(&mut self) -> io::Result<()> {
        let rows = self.rows;
        let [values, integers, text] = self.widths.map(|width| format!("({rows}, {width})"));
        self.timestamps.finish("<u8", &format!("({rows},)"))?;
        self.values.finish("<f8", &values)?;
        if let Some(file) = &mut self.integers {
            file.finish("<i8", &integers)?;
        }
        if let Some(files) = &mut self.text {
            files.indices.finish("<i8", &text)?;
            files
                .offsets
                .finish("<u8", &format!("({},)", files.strings + 1))?;
            files
                .bytes
                .finish("|u1", &format!("({},)", files.byte_count))?;
        }
        Ok(())
    }

    /// The renames are not one atomic step, so `columns.json` marks a complete
    /// set: it is removed first and put back last.
    fn persist(self) -> Result<()> {
        // Python readers and publishers flock the same directory. Keep it
        // locked through the last rename, including removal of stale files.
        let directory = File::open(&self.directory)?;
        directory.lock()?;
        let path = |name: &str| self.directory.join(name);
        // An earlier run here may have had columns of other types.
        for name in [NAMES_FILENAME, INTEGERS_FILENAME]
            .into_iter()
            .chain(TEXT_FILENAMES)
        {
            match fs::remove_file(path(name)) {
                Err(err) if err.kind() != io::ErrorKind::NotFound => {
                    return Err(err)
                        .with_context(|| format!("failed to replace {}", path(name).display()));
                }
                _ => {}
            }
        }
        self.timestamps.persist(&path(TIMESTAMPS_FILENAME))?;
        self.values.persist(&path(VALUES_FILENAME))?;
        if let Some(file) = self.integers {
            file.persist(&path(INTEGERS_FILENAME))?;
        }
        if let Some(files) = self.text {
            let [indices, offsets, bytes] = TEXT_FILENAMES;
            files.indices.persist(&path(indices))?;
            files.offsets.persist(&path(offsets))?;
            files.bytes.persist(&path(bytes))?;
        }
        let (file, guard) = self.names;
        drop(file);
        guard.persist(&path(NAMES_FILENAME))
    }
}

impl SampleSink for NpyOutput {
    fn write_header(&mut self, columns: &[String], types: &[ValueType]) -> io::Result<()> {
        // The timestamp, first, has its own array.
        let (columns, types) = (&columns[1..], &types[1..]);
        let count = |value_type| types.iter().filter(|other| **other == value_type).count();
        let (integers, text) = (count(ValueType::Integer), count(ValueType::Text));
        self.widths = [types.len() - text, integers, text];
        let [integer, indices, offsets, bytes] =
            self.optional.take().expect("one header per output");
        if integers > 0 {
            self.integers = Some(NpyFile::new(integer)?);
        }
        if text > 0 {
            self.text = Some(TextFiles::new([indices, offsets, bytes], text)?);
        }
        let names: Vec<_> = columns
            .iter()
            .zip(types)
            .map(|(name, value_type)| {
                let value_type = match value_type {
                    ValueType::Number => "number",
                    ValueType::Integer => "integer",
                    ValueType::Text => "text",
                };
                serde_json::json!({"name": name, "type": value_type})
            })
            .collect();
        self.names.0.write_all(&serde_json::to_vec(&names)?)
    }

    fn write_row(&mut self, row: &SampleRow) -> io::Result<()> {
        let cells = row.typed()?;
        self.timestamps.write(cells.timestamp_ns.to_le_bytes())?;
        for value in &cells.values {
            self.values.write(value.to_le_bytes())?;
        }
        if let Some(file) = &mut self.integers {
            for value in &cells.integers {
                file.write(value.to_le_bytes())?;
            }
        }
        if let Some(files) = &mut self.text {
            files.write_row(&cells.text)?;
        }
        debug_assert_eq!(
            [cells.values.len(), cells.integers.len(), cells.text.len()],
            self.widths
        );
        self.rows += 1;
        Ok(())
    }
}

impl TextFiles {
    fn new([indices, offsets, bytes]: [PendingFile; 3], columns: usize) -> io::Result<Self> {
        let mut offsets = NpyFile::new(offsets)?;
        offsets.write(0u64.to_le_bytes())?;
        Ok(Self {
            indices: NpyFile::new(indices)?,
            offsets,
            bytes: NpyFile::new(bytes)?,
            strings: 0,
            byte_count: 0,
            last: vec![None; columns],
        })
    }

    fn write_row(&mut self, cells: &[Option<String>]) -> io::Result<()> {
        for (cell, last) in cells.iter().zip(&mut self.last) {
            let index = match (cell, &*last) {
                (None, _) => -1,
                (Some(text), Some((previous, index))) if text == previous => *index,
                (Some(text), _) => {
                    let index = self.strings;
                    self.bytes.writer.write_all(text.as_bytes())?;
                    self.byte_count += text.len() as u64;
                    self.offsets.write(self.byte_count.to_le_bytes())?;
                    self.strings += 1;
                    *last = Some((text.clone(), index));
                    index
                }
            };
            self.indices.write(index.to_le_bytes())?;
        }
        Ok(())
    }
}

/// An array file whose row count is known only once the run ends: a
/// fixed-size header is reserved up front and filled in by [`Self::finish`].
struct NpyFile {
    writer: BufWriter<File>,
    guard: TempFileGuard,
}

impl NpyFile {
    fn new((file, guard): PendingFile) -> io::Result<Self> {
        let mut writer = BufWriter::with_capacity(WRITE_BUFFER_BYTES, file);
        writer.write_all(&[0; NPY_HEADER_BYTES])?;
        Ok(Self { writer, guard })
    }

    fn write(&mut self, cell: [u8; 8]) -> io::Result<()> {
        self.writer.write_all(&cell)
    }

    fn finish(&mut self, descr: &str, shape: &str) -> io::Result<()> {
        // Seeking flushes the buffered rows first.
        self.writer.seek(SeekFrom::Start(0))?;
        self.writer.write_all(&npy_header(descr, shape))?;
        self.writer.flush()
    }

    fn persist(self, destination: &Path) -> Result<()> {
        drop(self.writer);
        self.guard.persist(destination)
    }
}

/// A multiple of 64, as the format asks, and room for any shape we write.
const NPY_HEADER_BYTES: usize = 128;

/// A version 1.0 `.npy` header: magic, version, header length, then a Python
/// dict literal padded with spaces and ended by a newline.
fn npy_header(descr: &str, shape: &str) -> [u8; NPY_HEADER_BYTES] {
    const PREAMBLE_BYTES: usize = 10;
    let dict = format!("{{'descr': '{descr}', 'fortran_order': False, 'shape': {shape}, }}");
    assert!(PREAMBLE_BYTES + dict.len() < NPY_HEADER_BYTES);
    let mut header = [b' '; NPY_HEADER_BYTES];
    header[..8].copy_from_slice(b"\x93NUMPY\x01\x00");
    let dict_bytes = (NPY_HEADER_BYTES - PREAMBLE_BYTES) as u16;
    header[8..PREAMBLE_BYTES].copy_from_slice(&dict_bytes.to_le_bytes());
    header[PREAMBLE_BYTES..PREAMBLE_BYTES + dict.len()].copy_from_slice(dict.as_bytes());
    header[NPY_HEADER_BYTES - 1] = b'\n';
    header
}

/// A row's cells as `npy` output stores them: sampler flags, output Signals,
/// then lookaheads, each in the matrices its [`ValueType`] uses.
#[derive(Default)]
pub(crate) struct TypedCells {
    pub(crate) timestamp_ns: Timestamp,
    pub(crate) values: Vec<f64>,
    pub(crate) integers: Vec<i64>,
    pub(crate) text: Vec<Option<String>>,
}

/// Where one column's cells are in [`TypedCells`].
#[derive(Clone, Copy)]
pub(crate) enum ColumnSlot {
    Number(usize),
    Integer { value: usize, exact: usize },
    Text(usize),
}

impl ColumnSlot {
    pub(crate) fn assign(types: &[ValueType]) -> Vec<Self> {
        let (mut values, mut integers, mut text) = (0.., 0.., 0..);
        let next = |slots: &mut std::ops::RangeFrom<usize>| slots.next().expect("unbounded");
        types
            .iter()
            .map(|value_type| match value_type {
                ValueType::Number => Self::Number(next(&mut values)),
                ValueType::Integer => Self::Integer {
                    value: next(&mut values),
                    exact: next(&mut integers),
                },
                ValueType::Text => Self::Text(next(&mut text)),
            })
            .collect()
    }
}

impl TypedCells {
    /// Makes every cell blank.
    pub(crate) fn reset(&mut self, timestamp_ns: Timestamp, slots: &[ColumnSlot]) {
        self.timestamp_ns = timestamp_ns;
        self.values.clear();
        self.integers.clear();
        self.text.clear();
        for slot in slots {
            match slot {
                ColumnSlot::Number(_) => self.values.push(f64::NAN),
                ColumnSlot::Integer { .. } => {
                    self.values.push(f64::NAN);
                    self.integers.push(0);
                }
                ColumnSlot::Text(_) => self.text.push(None),
            }
        }
    }

    /// Fills the cell for a valid `snapshot`, leaving it blank otherwise.
    /// Refuses a value of a type other than the declared one, which the slot
    /// cannot hold.
    pub(crate) fn set(
        &mut self,
        slot: ColumnSlot,
        snapshot: Option<&SignalSnapshot>,
    ) -> Result<(), String> {
        let Some(snapshot) = snapshot.filter(|snapshot| snapshot.is_valid) else {
            return Ok(());
        };
        match (slot, &snapshot.value) {
            (ColumnSlot::Number(index), SignalValue::Number(value)) => self.values[index] = *value,
            (ColumnSlot::Integer { value, exact }, SignalValue::Integer(integer)) => {
                self.integers[exact] = i64::try_from(*integer)
                    .map_err(|_| format!("{integer} does not fit a 64-bit integer"))?;
                self.values[value] = *integer as f64;
            }
            (ColumnSlot::Text(index), SignalValue::Text(text)) => {
                self.text[index] = Some(text.clone());
            }
            (_, value) => {
                return Err(format!(
                    "its Signal published {value:?}, which is not the type its value_type declares"
                ));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "sample_output_tests.rs"]
mod tests;
