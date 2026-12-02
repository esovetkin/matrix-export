use std::{
    ffi::c_void,
    os::unix::ffi::OsStrExt,
    path::Path,
    ptr::NonNull,
    slice,
    sync::{Mutex, PoisonError},
};

use anyhow::{Result, bail};

static XAPIAN: Mutex<()> = Mutex::new(());
const MAX_WILDCARD_EXPANSION: usize = 256;

fn serialized<T>(operation: impl FnOnce() -> T) -> T {
    // Keep native calls from overlapping even when workers open separate handles.
    let _guard = XAPIAN.lock().unwrap_or_else(PoisonError::into_inner);
    operation()
}

#[derive(Debug)]
pub struct Modified;

impl std::fmt::Display for Modified {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Xapian reader revision changed")
    }
}

impl std::error::Error for Modified {}

#[derive(Debug)]
pub struct InvalidQuery;

impl std::fmt::Display for InvalidQuery {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Xapian operation failed (invalid search syntax)")
    }
}

impl std::error::Error for InvalidQuery {}

#[derive(Debug)]
pub struct WildcardTooBroad;

impl std::fmt::Display for WildcardTooBroad {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "search wildcards expand to more than {MAX_WILDCARD_EXPANSION} terms; use longer prefixes or fewer wildcards"
        )
    }
}

impl std::error::Error for WildcardTooBroad {}

#[derive(Debug)]
pub struct UnsupportedNgramWildcard;

impl UnsupportedNgramWildcard {
    pub const MESSAGE: &str = "Trailing wildcards are unsupported for CJK and other n-gram text. Use a quoted phrase to match contiguous characters.";
}

impl std::fmt::Display for UnsupportedNgramWildcard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(Self::MESSAGE)
    }
}

impl std::error::Error for UnsupportedNgramWildcard {}

#[repr(C)]
struct Input<'a> {
    data: *const u8,
    len: usize,
    lifetime: std::marker::PhantomData<&'a [u8]>,
}

impl<'a> From<&'a [u8]> for Input<'a> {
    fn from(bytes: &'a [u8]) -> Self {
        Self {
            data: bytes.as_ptr(),
            len: bytes.len(),
            lifetime: std::marker::PhantomData,
        }
    }
}

type Output = extern "C" fn(*mut c_void, *const u8, usize);

unsafe extern "C" {
    fn mx_open(
        path: Input<'_>,
        mode: i32,
        out: *mut *mut c_void,
        error: Output,
        context: *mut c_void,
    ) -> i32;
    fn mx_close(db: *mut c_void, writable: bool);
    fn mx_transaction(db: *mut c_void, action: i32, error: Output, context: *mut c_void) -> i32;
    fn mx_set_metadata(
        db: *mut c_void,
        key: Input<'_>,
        value: Input<'_>,
        error: Output,
        context: *mut c_void,
    ) -> i32;
    fn mx_read(
        db: *mut c_void,
        writable: bool,
        key: Input<'_>,
        revision: *mut u64,
        count: *mut u64,
        output: Output,
        result: *mut c_void,
        error: Output,
        context: *mut c_void,
    ) -> i32;
    fn mx_term_count(
        db: *mut c_void,
        term: Input<'_>,
        count: *mut u64,
        error: Output,
        context: *mut c_void,
    ) -> i32;
    fn mx_mutate(
        db: *mut c_void,
        terms: *const Input<'_>,
        count: usize,
        sort: Input<'_>,
        body: Input<'_>,
        data: Input<'_>,
        error: Output,
        context: *mut c_void,
    ) -> i32;
    fn mx_prepare_query(
        db: *mut c_void,
        text: Input<'_>,
        max_expansion: usize,
        out: *mut *mut c_void,
        error: Output,
        context: *mut c_void,
    ) -> i32;
    fn mx_close_query(query: *mut c_void);
    fn mx_term_documents(
        db: *mut c_void,
        term: Input<'_>,
        kind: Input<'_>,
        after: u32,
        limit: u32,
        last: *mut u32,
        output: Output,
        result: *mut c_void,
        error: Output,
        context: *mut c_void,
    ) -> i32;
    fn mx_query(
        db: *mut c_void,
        prepared: *const c_void,
        terms: *const Input<'_>,
        term_count: usize,
        lower: Input<'_>,
        upper: Input<'_>,
        order: i32,
        offset: u32,
        limit: u32,
        output: Output,
        result: *mut c_void,
        error: Output,
        context: *mut c_void,
    ) -> i32;
}

fn output_bytes(data: *const u8, len: usize) -> Vec<u8> {
    assert!(len == 0 || (!data.is_null() && len <= isize::MAX as usize));
    if len == 0 {
        Vec::new()
    } else {
        unsafe { slice::from_raw_parts(data, len) }.to_vec()
    }
}

extern "C" fn receive(context: *mut c_void, data: *const u8, len: usize) {
    *unsafe { &mut *context.cast::<Vec<u8>>() } = output_bytes(data, len);
}

extern "C" fn receive_row(context: *mut c_void, data: *const u8, len: usize) {
    unsafe { &mut *context.cast::<Vec<Vec<u8>>>() }.push(output_bytes(data, len));
}

fn native(operation: impl FnOnce(Output, *mut c_void) -> i32) -> Result<()> {
    let mut error = Vec::new();
    match serialized(|| operation(receive, (&raw mut error).cast())) {
        0 => Ok(()),
        2 => Err(Modified.into()),
        3 => Err(InvalidQuery.into()),
        4 => Err(WildcardTooBroad.into()),
        5 => Err(UnsupportedNgramWildcard.into()),
        _ => bail!(
            "Xapian operation failed ({})",
            String::from_utf8_lossy(&error)
        ),
    }
}

struct Handle {
    ptr: NonNull<c_void>,
    writable: bool,
}

impl Handle {
    fn open(path: &Path, mode: i32) -> Result<Self> {
        let mut ptr = std::ptr::null_mut();
        native(|error, context| unsafe {
            mx_open(
                path.as_os_str().as_bytes().into(),
                mode,
                &mut ptr,
                error,
                context,
            )
        })?;
        Ok(Self {
            ptr: NonNull::new(ptr).ok_or_else(|| anyhow::anyhow!("missing Xapian handle"))?,
            writable: mode != 0,
        })
    }

    fn state(&self, key: &str) -> Result<State> {
        let (mut revision, mut count, mut value) = (0, 0, Vec::new());
        native(|error, context| unsafe {
            mx_read(
                self.ptr.as_ptr(),
                self.writable,
                key.as_bytes().into(),
                &mut revision,
                &mut count,
                receive,
                (&raw mut value).cast(),
                error,
                context,
            )
        })?;
        Ok(State {
            revision,
            count,
            value,
        })
    }
}

impl Drop for Handle {
    fn drop(&mut self) {
        serialized(|| unsafe { mx_close(self.ptr.as_ptr(), self.writable) });
    }
}

pub struct State {
    pub revision: u64,
    pub count: u64,
    pub value: Vec<u8>,
}

pub struct Reader(Handle);
pub struct Writer(Handle);

#[derive(Default)]
pub enum Order {
    #[default]
    Oldest = 0,
    Newest = 1,
}

#[derive(Default)]
pub struct Query<'a> {
    pub prepared: Option<&'a PreparedQuery<'a>>,
    pub terms: &'a [&'a str],
    pub lower: &'a [u8],
    pub upper: &'a [u8],
    pub order: Order,
    pub offset: u32,
    pub limit: u32,
}

pub struct PreparedQuery<'a> {
    ptr: NonNull<c_void>,
    _reader: &'a Reader,
}

impl Drop for PreparedQuery<'_> {
    fn drop(&mut self) {
        serialized(|| unsafe { mx_close_query(self.ptr.as_ptr()) });
    }
}

impl Reader {
    pub fn open(path: &Path) -> Result<Self> {
        Ok(Self(Handle::open(path, 0)?))
    }

    pub fn state(&self, key: &str) -> Result<State> {
        self.0.state(key)
    }

    pub fn term_count(&self, term: &str) -> Result<u64> {
        let mut count = 0;
        native(|error, context| unsafe {
            mx_term_count(
                self.0.ptr.as_ptr(),
                term.as_bytes().into(),
                &mut count,
                error,
                context,
            )
        })?;
        Ok(count)
    }

    pub fn validate_query(&self, text: &str) -> Result<()> {
        native(|error, context| unsafe {
            mx_prepare_query(
                self.0.ptr.as_ptr(),
                text.as_bytes().into(),
                MAX_WILDCARD_EXPANSION,
                std::ptr::null_mut(),
                error,
                context,
            )
        })
    }

    pub fn prepare_query(&self, text: &str) -> Result<PreparedQuery<'_>> {
        let mut ptr = std::ptr::null_mut();
        native(|error, context| unsafe {
            mx_prepare_query(
                self.0.ptr.as_ptr(),
                text.as_bytes().into(),
                MAX_WILDCARD_EXPANSION,
                &mut ptr,
                error,
                context,
            )
        })?;
        Ok(PreparedQuery {
            ptr: NonNull::new(ptr).ok_or_else(|| anyhow::anyhow!("missing Xapian query"))?,
            _reader: self,
        })
    }

    pub fn term_documents(
        &self,
        term: &str,
        kind: &str,
        after: u32,
        limit: u32,
    ) -> Result<(u32, Vec<Vec<u8>>)> {
        let mut last = after;
        let mut rows = Vec::new();
        native(|error, context| unsafe {
            mx_term_documents(
                self.0.ptr.as_ptr(),
                term.as_bytes().into(),
                kind.as_bytes().into(),
                after,
                limit,
                &mut last,
                receive_row,
                (&raw mut rows).cast(),
                error,
                context,
            )
        })?;
        Ok((last, rows))
    }

    pub fn query(&self, query: Query<'_>) -> Result<Vec<Vec<u8>>> {
        let terms: Vec<_> = query
            .terms
            .iter()
            .map(|term| term.as_bytes().into())
            .collect();
        let mut rows = Vec::new();
        native(|error, context| unsafe {
            mx_query(
                self.0.ptr.as_ptr(),
                query.prepared.map_or(std::ptr::null(), |prepared| {
                    prepared.ptr.as_ptr().cast_const()
                }),
                terms.as_ptr(),
                terms.len(),
                query.lower.into(),
                query.upper.into(),
                query.order as i32,
                query.offset,
                query.limit,
                receive_row,
                (&raw mut rows).cast(),
                error,
                context,
            )
        })?;
        Ok(rows)
    }
}

impl Writer {
    pub fn open(path: &Path, create: bool) -> Result<Self> {
        Ok(Self(Handle::open(path, if create { 2 } else { 1 })?))
    }

    pub fn state(&self, key: &str) -> Result<State> {
        self.0.state(key)
    }

    fn action(&self, action: i32) -> Result<()> {
        native(|error, context| unsafe {
            mx_transaction(self.0.ptr.as_ptr(), action, error, context)
        })
    }

    pub fn begin(&mut self) -> Result<Transaction<'_>> {
        self.action(0)?;
        Ok(Transaction {
            writer: self,
            active: true,
        })
    }
}

pub struct Transaction<'a> {
    writer: &'a mut Writer,
    active: bool,
}

impl Transaction<'_> {
    pub fn metadata(&self, key: &str, value: &[u8]) -> Result<()> {
        native(|error, context| unsafe {
            mx_set_metadata(
                self.writer.0.ptr.as_ptr(),
                key.as_bytes().into(),
                value.into(),
                error,
                context,
            )
        })
    }

    pub fn replace(&self, terms: &[&str], sort: &[u8], body: &str, data: &[u8]) -> Result<()> {
        assert!(terms.len() >= 2);
        self.mutate(terms, sort, body, data)
    }

    pub fn delete(&self, key: &str) -> Result<()> {
        self.mutate(&[key], &[], "", &[])
    }

    fn mutate(&self, terms: &[&str], sort: &[u8], body: &str, data: &[u8]) -> Result<()> {
        let terms: Vec<_> = terms.iter().map(|term| term.as_bytes().into()).collect();
        native(|error, context| unsafe {
            mx_mutate(
                self.writer.0.ptr.as_ptr(),
                terms.as_ptr(),
                terms.len(),
                sort.into(),
                body.as_bytes().into(),
                data.into(),
                error,
                context,
            )
        })
    }

    pub fn commit(mut self) -> Result<()> {
        self.active = false;
        self.writer.action(1)
    }
}

impl Drop for Transaction<'_> {
    fn drop(&mut self) {
        if self.active {
            let _ = self.writer.action(2);
        }
    }
}
