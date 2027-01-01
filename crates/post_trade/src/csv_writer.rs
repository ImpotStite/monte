//! A buffered CSV writer that escapes fields as RFC 4180 requires.

use std::{
    fmt::{Display, Write as FmtWrite},
    fs::{self, File, OpenOptions},
    io::{self, BufRead, BufReader, BufWriter, Write},
    path::Path,
};

const CSV_BUFFER_CAPACITY: usize = 1024 * 1024;

// Prices and quantities often recur across adjacent actions and responses.
// A collision only replaces the previous value. Compare the full bits so
// signed zero and adjacent prices always keep their own spelling.
#[derive(Clone, Copy, Default)]
struct FloatCell {
    bits: u64,
    len: u8,
    bytes: [u8; 24],
}

const CACHE_BITS: u32 = 7;
type FloatCache = [FloatCell; 1 << CACHE_BITS];

pub struct CsvFile<W> {
    file: W,
    scratch: String,
    floats: Box<FloatCache>,
}

impl CsvFile<BufWriter<File>> {
    pub fn create(path: &Path, header: &[&str]) -> io::Result<Self> {
        Self::create_with_capacity(path, header, CSV_BUFFER_CAPACITY)
    }

    /// [`Self::create`] with a buffer of `capacity` bytes, for a caller that
    /// keeps many files open.
    pub(crate) fn create_with_capacity(
        path: &Path,
        header: &[&str],
        capacity: usize,
    ) -> io::Result<Self> {
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)?;
        }
        let mut file = BufWriter::with_capacity(capacity, File::create(path)?);
        write_csv_line(&mut file, header.iter().copied())?;
        Ok(Self {
            file,
            scratch: String::with_capacity(64),
            floats: Box::new([FloatCell::default(); 1 << CACHE_BITS]),
        })
    }

    pub fn append(path: &Path, header: &[&str]) -> io::Result<Self> {
        let file_is_empty = match fs::metadata(path) {
            Ok(metadata) => metadata.len() == 0,
            Err(error) if error.kind() == io::ErrorKind::NotFound => true,
            Err(error) => return Err(error),
        };
        if !file_is_empty {
            check_header(path, header)?;
        }
        let mut file = open_append_file(path)?;
        if file_is_empty {
            write_csv_line(&mut file, header.iter().copied())?;
        }
        Ok(Self {
            file,
            scratch: String::with_capacity(64),
            floats: Box::new([FloatCell::default(); 1 << CACHE_BITS]),
        })
    }
}

impl<W: Write> CsvFile<W> {
    #[cfg(test)]
    pub(crate) fn with_header(mut file: W, header: &[&str]) -> io::Result<Self> {
        write_csv_line(&mut file, header.iter().copied())?;
        Ok(Self {
            file,
            scratch: String::with_capacity(64),
            floats: Box::new([FloatCell::default(); 1 << CACHE_BITS]),
        })
    }

    #[cfg(test)]
    pub(crate) fn into_inner(self) -> W {
        self.file
    }

    pub fn write_row(
        &mut self,
        write_fields: impl FnOnce(&mut CsvRow<'_, W>) -> io::Result<()>,
    ) -> io::Result<()> {
        let mut row = CsvRow {
            file: &mut self.file,
            first: true,
            scratch: &mut self.scratch,
            floats: &mut self.floats,
        };
        write_fields(&mut row)?;
        row.finish()
    }

    pub fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

pub struct CsvRow<'a, W> {
    file: &'a mut W,
    first: bool,
    scratch: &'a mut String,
    floats: &'a mut FloatCache,
}

impl<W: Write> CsvRow<'_, W> {
    pub fn empty_field(&mut self) -> io::Result<()> {
        self.field_str("")
    }

    pub fn field_str(&mut self, field: &str) -> io::Result<()> {
        self.write_separator()?;
        write_csv_field(self.file, field)
    }

    pub fn field_option_str(&mut self, field: Option<&str>) -> io::Result<()> {
        self.field_str(field.unwrap_or_default())
    }

    pub fn field_display(&mut self, value: impl Display) -> io::Result<()> {
        self.write_separator()?;
        write!(self.file, "{value}")
    }

    pub fn field_option_display<T: Display>(&mut self, value: Option<T>) -> io::Result<()> {
        if let Some(value) = value {
            self.field_display(value)
        } else {
            self.empty_field()
        }
    }

    pub fn field_f64(&mut self, value: f64) -> io::Result<()> {
        self.write_separator()?;
        if value.is_finite() {
            let bits = value.to_bits();
            // Use the high bits of a multiplicative hash. The low mantissa
            // bits alone collide for integers and common tick sizes.
            let slot = bits.wrapping_mul(0x9e37_79b9_7f4a_7c15) >> (64 - CACHE_BITS);
            let cell = &mut self.floats[slot as usize];
            if cell.len != 0 && cell.bits == bits {
                return self.file.write_all(&cell.bytes[..usize::from(cell.len)]);
            }
            let mut buf = ryu::Buffer::new();
            let s = buf.format_finite(value);
            // ryu breaks a tie between two shortest decimals toward an even
            // last digit, and Display away from zero. Ties are rare, so leave
            // them to Display.
            if !s.as_bytes().contains(&b'e') && !is_shortest_decimal_tie(value, s) {
                let s = s.strip_suffix(".0").unwrap_or(s);
                if s.len() <= cell.bytes.len() {
                    cell.bytes[..s.len()].copy_from_slice(s.as_bytes());
                    cell.bits = bits;
                    cell.len = s.len() as u8;
                }
                return self.file.write_all(s.as_bytes());
            }
        }
        write!(self.file, "{value}")
    }

    pub fn field_option_f64(&mut self, value: Option<f64>) -> io::Result<()> {
        if let Some(value) = value {
            self.field_f64(value)
        } else {
            self.empty_field()
        }
    }

    pub fn field_u64(&mut self, value: u64) -> io::Result<()> {
        self.write_separator()?;
        write_u64(self.file, value)
    }

    pub fn field_option_u64(&mut self, value: Option<u64>) -> io::Result<()> {
        if let Some(value) = value {
            self.field_u64(value)
        } else {
            self.empty_field()
        }
    }

    pub fn field_bool(&mut self, value: bool) -> io::Result<()> {
        self.write_separator()?;
        self.file.write_all(if value { b"true" } else { b"false" })
    }

    pub fn field_display_escaped(&mut self, value: impl Display) -> io::Result<()> {
        self.write_separator()?;
        self.scratch.clear();
        write!(self.scratch, "{value}").expect("write to string");
        write_csv_field(self.file, self.scratch)
    }

    fn finish(&mut self) -> io::Result<()> {
        self.file.write_all(b"\n")
    }

    fn write_separator(&mut self) -> io::Result<()> {
        if self.first {
            self.first = false;
            Ok(())
        } else {
            self.file.write_all(b",")
        }
    }
}

pub(crate) fn open_append_file(path: &Path) -> io::Result<BufWriter<File>> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)?;
    }
    let file = OpenOptions::new().create(true).append(true).open(path)?;
    Ok(BufWriter::with_capacity(CSV_BUFFER_CAPACITY, file))
}

/// Refuses a file another build started with different columns: rows added to
/// it would not line up with its header.
fn check_header(path: &Path, header: &[&str]) -> io::Result<()> {
    let mut found = String::new();
    BufReader::new(File::open(path)?).read_line(&mut found)?;
    let mut expected = Vec::new();
    write_csv_line(&mut expected, header.iter().copied())?;
    if found.as_bytes() == expected {
        return Ok(());
    }
    Err(io::Error::new(
        io::ErrorKind::InvalidData,
        format!(
            "{} has different columns from the ones this build writes; move it aside to start a new file",
            path.display()
        ),
    ))
}

fn write_csv_line(
    file: &mut impl Write,
    fields: impl IntoIterator<Item = impl AsRef<str>>,
) -> io::Result<()> {
    for (index, field) in fields.into_iter().enumerate() {
        if index > 0 {
            file.write_all(b",")?;
        }
        write_csv_field(file, field.as_ref())?;
    }
    file.write_all(b"\n")
}

pub fn write_csv_field<W: Write + ?Sized>(file: &mut W, field: &str) -> io::Result<()> {
    if !field
        .bytes()
        .any(|byte| matches!(byte, b',' | b'"' | b'\n' | b'\r'))
    {
        return file.write_all(field.as_bytes());
    }

    file.write_all(b"\"")?;
    for (index, chunk) in field.split('"').enumerate() {
        if index > 0 {
            file.write_all(b"\"\"")?;
        }
        file.write_all(chunk.as_bytes())?;
    }
    file.write_all(b"\"")
}

fn write_u64(file: &mut impl Write, mut value: u64) -> io::Result<()> {
    let mut buf = [0u8; 24];
    let mut i = buf.len();
    loop {
        i -= 1;
        buf[i] = b'0' + (value % 10) as u8;
        value /= 10;
        if value == 0 {
            break;
        }
    }
    file.write_all(&buf[i..])
}

/// Whether `value` lies exactly halfway between `shortest` (ryu's
/// non-exponent output for it) and the next decimal of the same length.
///
/// A finite `f64` is `m * 2^e`. With `m`'s trailing zero bits removed and
/// `e < 0`, its exact decimal has `-e` digits after the point, the last a 5.
/// It is a tie exactly when that is one digit more than `shortest` has.
fn is_shortest_decimal_tie(value: f64, shortest: &str) -> bool {
    let Some(point) = shortest.find('.') else {
        return false;
    };
    let shortest_digits = (shortest.len() - point - 1) as i32;
    let bits = value.to_bits();
    let biased_exponent = ((bits >> 52) & 0x7ff) as i32;
    let fraction = bits & ((1u64 << 52) - 1);
    let (mantissa, exponent) = if biased_exponent == 0 {
        (fraction, -1074)
    } else {
        (fraction | (1u64 << 52), biased_exponent - 1075)
    };
    if mantissa == 0 {
        return false;
    }
    let exact_digits = -(exponent + mantissa.trailing_zeros() as i32);
    exact_digits == shortest_digits + 1
}

#[cfg(test)]
mod tests {
    use super::*;

    fn single_field(write_fn: impl FnOnce(&mut CsvRow<'_, Vec<u8>>) -> io::Result<()>) -> String {
        let mut csv = CsvFile::with_header(Vec::new(), &["v"]).unwrap();
        csv.write_row(write_fn).unwrap();
        let output = String::from_utf8(csv.into_inner()).unwrap();
        output.lines().nth(1).unwrap().to_owned()
    }

    #[test]
    fn repeated_and_colliding_floats_match_display_across_rows() {
        let mut csv = CsvFile::with_header(Vec::new(), &["v"]).unwrap();
        let mut expected = String::from("v\n");
        for i in 0..512 {
            for v in [0.0, -0.0, i as f64, 0.001, 0.001, f64::MAX, 0.001] {
                csv.write_row(|row| row.field_f64(v)).unwrap();
                writeln!(expected, "{v}").unwrap();
            }
        }
        assert_eq!(csv.into_inner(), expected.as_bytes());
    }

    #[test]
    fn field_f64_matches_display() {
        let values = [
            0.0,
            -0.0,
            1.0,
            -1.0,
            100.0,
            99.97,
            0.00001,
            0.000001,
            1e-12,
            1e15,
            1e16,
            1e20,
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
            79557.7,
            0.018783,
            -0.0005099999999999998,
            f64::MIN,
            f64::MAX,
            f64::MIN_POSITIVE,
            f64::EPSILON,
            5e-324,
            // Ties between two shortest decimals, where ryu alone rounds the
            // last digit to even and Display rounds it away from zero.
            #[allow(clippy::excessive_precision)]
            1690060720831323.25,
            #[allow(clippy::excessive_precision)]
            233115890514796.125,
            #[allow(clippy::excessive_precision)]
            -26829767983277.3125,
            #[allow(clippy::excessive_precision)]
            -80268389491067.125,
            0.5,
            2.5,
        ];
        for v in values {
            assert_eq!(
                single_field(|row| row.field_f64(v)),
                format!("{v}"),
                "mismatch for f64 {v:?}"
            );
            assert_eq!(
                single_field(|row| row.field_option_f64(Some(v))),
                format!("{v}"),
                "mismatch for Some({v:?})"
            );
        }
        assert_eq!(single_field(|row| row.field_option_f64(None)), "");
    }

    #[test]
    fn field_f64_matches_display_on_random_values() {
        // xorshift64, so every run checks the same values.
        let mut state = 0x9E37_79B9_7F4A_7C15u64;
        let mut next = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        for _ in 0..25_000 {
            // Any bit pattern, then a value of the form n + k / 2^j, the
            // kind that can tie.
            let v = f64::from_bits(next());
            assert_eq!(
                single_field(|row| row.field_f64(v)),
                format!("{v}"),
                "mismatch for f64 {v:?}"
            );
            let j = (next() % 40) as i32 + 1;
            let v = (next() >> 20) as f64 + ((next() % (1 << 20)) | 1) as f64 / 2f64.powi(j);
            assert_eq!(
                single_field(|row| row.field_f64(v)),
                format!("{v}"),
                "mismatch for f64 {v:?}"
            );
        }
    }

    #[test]
    fn field_u64_matches_display() {
        for v in [0u64, 1, 42, 1_796_299_750_363_611_191, u64::MAX] {
            assert_eq!(
                single_field(|row| row.field_u64(v)),
                format!("{v}"),
                "mismatch for u64 {v}"
            );
            assert_eq!(
                single_field(|row| row.field_option_u64(Some(v))),
                format!("{v}"),
                "mismatch for Option<u64> Some({v})"
            );
        }
        assert_eq!(single_field(|row| row.field_option_u64(None)), "");
    }

    #[test]
    fn field_bool_matches_display() {
        assert_eq!(single_field(|row| row.field_bool(true)), "true");
        assert_eq!(single_field(|row| row.field_bool(false)), "false");
    }

    #[test]
    fn append_refuses_a_file_with_other_columns() {
        let path = std::env::temp_dir().join(format!("monte-append-{}.csv", std::process::id()));
        CsvFile::create(&path, &["a", "b"])
            .unwrap()
            .flush()
            .unwrap();

        let mut same = CsvFile::append(&path, &["a", "b"]).unwrap();
        same.write_row(|row| {
            row.field_u64(1)?;
            row.field_u64(2)
        })
        .unwrap();
        same.flush().unwrap();
        let error = CsvFile::append(&path, &["a", "b", "c"]).err().unwrap();

        let contents = fs::read_to_string(&path).unwrap();
        fs::remove_file(&path).unwrap();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert_eq!(contents, "a,b\n1,2\n");
    }
}
