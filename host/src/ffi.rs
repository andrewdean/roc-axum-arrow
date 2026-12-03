use crate::wire::{WireError, WireReader, WireWriter};
use std::{
    alloc::{Layout, alloc, dealloc, realloc},
    ffi::c_void,
    mem::{align_of, offset_of, size_of},
    ptr, slice,
    sync::atomic::{AtomicIsize, Ordering},
};
use thiserror::Error;

const HEADER_SIZE: usize = size_of::<usize>();
const REFCOUNT_STATIC_DATA: isize = 0;
const REFCOUNT_FRAME: isize = isize::MIN;
const SEAMLESS_SLICE_TAG: usize = 1;

// Wire discriminants matching `platform/main.roc`
const EVENT_HTTP_ACTION: u8 = 1;
const EVENT_TICKET_MINTED: u8 = 2;

const CMD_MINT_FLIGHT_TICKET: u8 = 1;
const CMD_PATCH_ELEMENTS: u8 = 2;
const CMD_REPLACE_URL: u8 = 3;

const SUB_ISLAND: u8 = 1;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum FfiWireError {
    #[error(transparent)]
    Wire(#[from] WireError),
    #[error("unknown Wire HostCmd tag: {0}")]
    UnknownCmdTag(u8),
    #[error("unknown Wire HostSub tag: {0}")]
    UnknownSubTag(u8),
}

// --- Roc 0.1.0 C-ABI runtime symbols (matches src/builtins/host_abi.zig ExternHostFns) ---

#[unsafe(no_mangle)]
pub unsafe extern "C" fn roc_alloc(length: usize, alignment: usize) -> *mut c_void {
    unsafe {
        let align = alignment.max(align_of::<usize>()).next_power_of_two();
        let total = length.checked_add(align).expect("roc_alloc size overflow");
        let layout = Layout::from_size_align(total, align).expect("valid roc_alloc layout");
        let raw = alloc(layout);
        if raw.is_null() {
            eprintln!("[roc_alloc] out of memory (requested {length} bytes, align {alignment})");
            std::process::abort();
        }
        let data_ptr = raw.add(align);
        *(data_ptr.sub(HEADER_SIZE) as *mut usize) = total;
        data_ptr as *mut c_void
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn roc_dealloc(ptr: *mut c_void, alignment: usize) {
    unsafe {
        if ptr.is_null() {
            return;
        }
        let align = alignment.max(align_of::<usize>()).next_power_of_two();
        let data_ptr = ptr as *mut u8;
        let total = *(data_ptr.sub(HEADER_SIZE) as *const usize);
        let raw = data_ptr.sub(align);
        let layout = Layout::from_size_align(total, align).expect("valid roc_dealloc layout");
        dealloc(raw, layout);
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn roc_realloc(
    ptr: *mut c_void,
    new_length: usize,
    alignment: usize,
) -> *mut c_void {
    unsafe {
        if ptr.is_null() {
            return roc_alloc(new_length, alignment);
        }
        let align = alignment.max(align_of::<usize>()).next_power_of_two();
        let old_data = ptr as *mut u8;
        let old_total = *(old_data.sub(HEADER_SIZE) as *const usize);
        let old_raw = old_data.sub(align);
        let old_layout = Layout::from_size_align(old_total, align).expect("valid old layout");

        let new_total = new_length
            .checked_add(align)
            .expect("roc_realloc size overflow");
        let new_raw = realloc(old_raw, old_layout, new_total);
        if new_raw.is_null() {
            eprintln!("[roc_realloc] out of memory (requested {new_length} bytes)");
            std::process::abort();
        }
        let new_data = new_raw.add(align);
        *(new_data.sub(HEADER_SIZE) as *mut usize) = new_total;
        new_data as *mut c_void
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn roc_dbg(bytes: *const u8, len: usize) {
    unsafe {
        if bytes.is_null() || len == 0 {
            return;
        }
        let s = slice::from_raw_parts(bytes, len);
        eprintln!("[roc dbg] {}", String::from_utf8_lossy(s));
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn roc_expect_failed(bytes: *const u8, len: usize) {
    unsafe {
        if bytes.is_null() || len == 0 {
            return;
        }
        let s = slice::from_raw_parts(bytes, len);
        eprintln!("[roc expect failed] {}", String::from_utf8_lossy(s));
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn roc_crashed(bytes: *const u8, len: usize) {
    unsafe {
        let msg = if bytes.is_null() || len == 0 {
            String::from("(empty crash message)")
        } else {
            String::from_utf8_lossy(slice::from_raw_parts(bytes, len)).into_owned()
        };
        eprintln!("[roc crashed] {msg}");
        std::process::abort();
    }
}

/// Runtime representation of an opaque Roc `Box(Model)` pointer.
pub type RocBox = *mut c_void;

/// C-ABI layout for Roc 0.1.0 `List(U8)` (matches `src/builtins/list.zig` `RocList`).
#[repr(C)]
pub struct RocList {
    bytes: *mut u8,
    length: usize,
    capacity_or_alloc_ptr: usize,
}

/// C-ABI layout for Roc 0.1.0 tuple `(Box(Model), List(U8))`.
/// Both fields have alignment == `align_of::<usize>()`, preserving tuple index order (`_0`, `_1`).
#[repr(C)]
pub struct RocStepResult {
    pub model: RocBox,
    pub wire_out: RocList,
}

// Compile-time ABI layout guards.
#[cfg(target_pointer_width = "64")]
const _: () = {
    assert!(size_of::<RocBox>() == 8);
    assert!(align_of::<RocBox>() == 8);
    assert!(size_of::<RocList>() == 24);
    assert!(align_of::<RocList>() == 8);
    assert!(offset_of!(RocList, bytes) == 0);
    assert!(offset_of!(RocList, length) == 8);
    assert!(offset_of!(RocList, capacity_or_alloc_ptr) == 16);
    assert!(size_of::<RocStepResult>() == 32);
    assert!(align_of::<RocStepResult>() == 8);
    assert!(offset_of!(RocStepResult, model) == 0);
    assert!(offset_of!(RocStepResult, wire_out) == 8);
};

#[cfg(target_pointer_width = "32")]
const _: () = {
    assert!(size_of::<RocBox>() == 4);
    assert!(size_of::<RocList>() == 12);
    assert!(size_of::<RocStepResult>() == 16);
    assert!(offset_of!(RocStepResult, model) == 0);
    assert!(offset_of!(RocStepResult, wire_out) == 4);
};

impl RocList {
    pub fn empty() -> Self {
        Self {
            bytes: ptr::null_mut(),
            length: 0,
            capacity_or_alloc_ptr: 0,
        }
    }

    /// Allocates a Roc 0.1.0 `List(U8)` with a leading refcount of `1` using `roc_alloc`.
    pub fn from_bytes(src: &[u8]) -> Self {
        if src.is_empty() {
            return Self::empty();
        }
        let ptr_width = size_of::<usize>();
        let alloc_len = src.len().checked_add(ptr_width).expect("RocList overflow");
        unsafe {
            let raw = roc_alloc(alloc_len, ptr_width) as *mut u8;
            let data_ptr = raw.add(ptr_width);
            *(data_ptr.sub(ptr_width) as *mut isize) = 1;
            ptr::copy_nonoverlapping(src.as_ptr(), data_ptr, src.len());
            Self {
                bytes: data_ptr,
                length: src.len(),
                capacity_or_alloc_ptr: src.len() << 1,
            }
        }
    }

    pub fn as_slice(&self) -> &[u8] {
        if self.bytes.is_null() || self.length == 0 {
            &[]
        } else {
            unsafe { slice::from_raw_parts(self.bytes, self.length) }
        }
    }

    /// Releases an owned `List(U8)` returned by Roc, respecting static/frame refcounts
    /// and seamless slices.
    pub fn free_owned(self) {
        if self.bytes.is_null() {
            return;
        }
        let alloc_data_ptr = if (self.capacity_or_alloc_ptr & SEAMLESS_SLICE_TAG) != 0 {
            (self.capacity_or_alloc_ptr & !SEAMLESS_SLICE_TAG) as *mut u8
        } else {
            self.bytes
        };
        if alloc_data_ptr.is_null() {
            return;
        }
        let ptr_width = size_of::<usize>();
        unsafe {
            let rc_ptr = alloc_data_ptr.sub(ptr_width) as *mut AtomicIsize;
            let rc = (*rc_ptr).load(Ordering::Relaxed);
            if rc == REFCOUNT_STATIC_DATA || rc == REFCOUNT_FRAME {
                return;
            }
            let prev = (*rc_ptr).fetch_sub(1, Ordering::AcqRel);
            if prev == 1 {
                roc_dealloc(rc_ptr as *mut c_void, align_of::<usize>());
            }
        }
    }
}

/// Private RAII Drop guard over an owned `RocList` returned from FFI, keeping `#[repr(C)] RocList`
/// trivial across the C-ABI while guaranteeing leak-free release on early `?` or unwind.
struct OwnedRocList(Option<RocList>);

impl OwnedRocList {
    fn new(list: RocList) -> Self {
        Self(Some(list))
    }

    fn as_slice(&self) -> &[u8] {
        self.0.as_ref().map_or(&[], RocList::as_slice)
    }
}

impl Drop for OwnedRocList {
    fn drop(&mut self) {
        if let Some(list) = self.0.take() {
            list.free_owned();
        }
    }
}

#[cfg(not(test))]
unsafe extern "C" {
    fn roc_init(flags: RocList) -> RocStepResult;
    fn roc_update(model: RocBox, event: RocList) -> RocStepResult;
    fn roc_drop_model(model: RocBox);
}

#[cfg(test)]
mod test_stubs {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    pub(super) static DROPPED_MODELS: AtomicUsize = AtomicUsize::new(0);

    fn empty_step_wire() -> RocList {
        let mut w = WireWriter::new();
        w.u32(0).u32(0);
        RocList::from_bytes(&w.finish())
    }

    pub(super) unsafe extern "C" fn roc_init(flags: RocList) -> RocStepResult {
        flags.free_owned();
        let boxed = Box::into_raw(Box::new(1usize)) as RocBox;
        RocStepResult {
            model: boxed,
            wire_out: empty_step_wire(),
        }
    }

    pub(super) unsafe extern "C" fn roc_update(model: RocBox, event: RocList) -> RocStepResult {
        event.free_owned();
        let prev = unsafe { *Box::from_raw(model as *mut usize) };
        let next = Box::into_raw(Box::new(prev + 1)) as RocBox;
        RocStepResult {
            model: next,
            wire_out: empty_step_wire(),
        }
    }

    pub(super) unsafe extern "C" fn roc_drop_model(model: RocBox) {
        if !model.is_null() {
            unsafe {
                drop(Box::from_raw(model as *mut usize));
            }
            DROPPED_MODELS.fetch_add(1, Ordering::SeqCst);
        }
    }
}

#[cfg(test)]
use test_stubs::{roc_drop_model, roc_init, roc_update};

/// RAII wrapper around an owned opaque Roc `Box(Model)`.
/// Dropping it invokes Roc's compiler-generated `roc_drop_model` to recursively decref
/// the entire `Model` graph without the Rust host ever knowing its layout.
pub struct OwnedRocModel(RocBox);

// Safety: Roc values are immutable, refcounts in Roc 0.1.0 use atomic ops, and each
// `OwnedRocModel` is exclusively owned by a single session's async Mutex.
unsafe impl Send for OwnedRocModel {}

impl OwnedRocModel {
    fn from_raw(ptr: RocBox) -> Self {
        Self(ptr)
    }

    fn into_raw(self) -> RocBox {
        let ptr = self.0;
        std::mem::forget(self);
        ptr
    }
}

impl Drop for OwnedRocModel {
    fn drop(&mut self) {
        if !self.0.is_null() {
            unsafe { roc_drop_model(self.0) };
            self.0 = ptr::null_mut();
        }
    }
}

pub enum HostEvent<'a> {
    HttpAction { path: &'a str, signals_json: &'a str },
    TicketMinted { ticket: &'a str },
}

#[derive(Debug, PartialEq, Eq)]
pub enum HostCmd {
    MintFlightTicket { dataset: String, filter: String },
    PatchElements { selector: String, html: String },
    ReplaceUrl { url: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HostSub {
    Island {
        id: String,
        selector: String,
        dataset: String,
        filter: String,
        render_key: String,
        html_template: String,
    },
}

pub struct TeaStepOutput {
    pub model: OwnedRocModel,
    pub cmds: Vec<HostCmd>,
    pub subs: Vec<HostSub>,
}

fn encode_event_wire(event: HostEvent<'_>) -> Vec<u8> {
    let mut w = WireWriter::new();
    match event {
        HostEvent::HttpAction { path, signals_json } => {
            w.u8(EVENT_HTTP_ACTION).str(path).str(signals_json);
        }
        HostEvent::TicketMinted { ticket } => {
            w.u8(EVENT_TICKET_MINTED).str(ticket);
        }
    }
    w.finish()
}

fn decode_cmd(r: &mut WireReader<'_>) -> Result<HostCmd, FfiWireError> {
    match r.u8()? {
        CMD_MINT_FLIGHT_TICKET => Ok(HostCmd::MintFlightTicket {
            dataset: r.str()?,
            filter: r.str()?,
        }),
        CMD_PATCH_ELEMENTS => Ok(HostCmd::PatchElements {
            selector: r.str()?,
            html: r.str()?,
        }),
        CMD_REPLACE_URL => Ok(HostCmd::ReplaceUrl { url: r.str()? }),
        other => Err(FfiWireError::UnknownCmdTag(other)),
    }
}

fn decode_sub(r: &mut WireReader<'_>) -> Result<HostSub, FfiWireError> {
    match r.u8()? {
        SUB_ISLAND => Ok(HostSub::Island {
            id: r.str()?,
            selector: r.str()?,
            dataset: r.str()?,
            filter: r.str()?,
            render_key: r.str()?,
            html_template: r.str()?,
        }),
        other => Err(FfiWireError::UnknownSubTag(other)),
    }
}

fn decode_step_wire(bytes: &[u8]) -> Result<(Vec<HostCmd>, Vec<HostSub>), FfiWireError> {
    let mut r = WireReader::new(bytes);

    let cmd_count = r.u32()? as usize;
    let cmds: Vec<HostCmd> = (0..cmd_count)
        .map(|_| decode_cmd(&mut r))
        .collect::<Result<_, _>>()?;

    let sub_count = r.u32()? as usize;
    let subs: Vec<HostSub> = (0..sub_count)
        .map(|_| decode_sub(&mut r))
        .collect::<Result<_, _>>()?;

    Ok((cmds, subs))
}

fn finalize_step(out: RocStepResult) -> Result<TeaStepOutput, FfiWireError> {
    let model = OwnedRocModel::from_raw(out.model);
    let wire_out = OwnedRocList::new(out.wire_out);
    let (cmds, subs) = decode_step_wire(wire_out.as_slice())?;
    Ok(TeaStepOutput { model, cmds, subs })
}

pub fn init_tea(flags_json: &str) -> Result<TeaStepOutput, FfiWireError> {
    let mut w = WireWriter::new();
    w.str(flags_json);
    let flags_list = RocList::from_bytes(&w.finish());
    let out = unsafe { roc_init(flags_list) };
    finalize_step(out)
}

pub fn update_tea(model: OwnedRocModel, event: HostEvent<'_>) -> Result<TeaStepOutput, FfiWireError> {
    let event_bytes = encode_event_wire(event);
    let event_list = RocList::from_bytes(&event_bytes);
    // Ownership of both `raw_model` and `event_list` transfers to Roc.
    let raw_model = model.into_raw();
    let out = unsafe { roc_update(raw_model, event_list) };
    finalize_step(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roc_list_roundtrip_and_free() {
        let payload = b"hello roc 0.1.0";
        let list = OwnedRocList::new(RocList::from_bytes(payload));
        assert_eq!(list.as_slice(), payload);
    }

    #[test]
    fn roc_alloc_realloc_dealloc() {
        unsafe {
            let p = roc_alloc(16, 8);
            assert!(!p.is_null());
            ptr::write_bytes(p as *mut u8, 0xAB, 16);
            let p2 = roc_realloc(p, 128, 8);
            assert!(!p2.is_null());
            assert_eq!(*(p2 as *const u8), 0xAB);
            roc_dealloc(p2, 8);
        }
    }

    #[test]
    fn owned_roc_model_init_update_and_drop() {
        let before = test_stubs::DROPPED_MODELS.load(Ordering::SeqCst);
        let step0 = init_tea("{}").expect("init_tea should succeed");
        assert!(step0.cmds.is_empty());
        assert!(step0.subs.is_empty());

        let step1 = update_tea(
            step0.model,
            HostEvent::HttpAction {
                path: "/init",
                signals_json: "{}",
            },
        )
        .expect("update_tea should succeed");
        assert!(step1.cmds.is_empty());
        assert!(step1.subs.is_empty());

        drop(step1.model);
        assert_eq!(
            test_stubs::DROPPED_MODELS.load(Ordering::SeqCst),
            before + 1
        );
    }

    #[test]
    fn step_wire_codec_roundtrips_cmds_and_subs() {
        let mut w = WireWriter::new();
        w.u32(2)
            .u8(CMD_PATCH_ELEMENTS)
            .str("#toolbar")
            .str("<div id=\"toolbar\">hi</div>")
            .u8(CMD_REPLACE_URL)
            .str("/?view=trades&side=BUY")
            .u32(1)
            .u8(SUB_ISLAND)
            .str("live-grid")
            .str("#live-grid")
            .str("trades-10m.csv")
            .str("{\"predicates\":[]}")
            .str("trade_id")
            .str("<arrow-grid ticket=\"__FLIGHT_TICKET__\"></arrow-grid>");

        let (cmds, subs) = decode_step_wire(&w.finish()).expect("decode wire");
        assert_eq!(
            cmds,
            vec![
                HostCmd::PatchElements {
                    selector: "#toolbar".into(),
                    html: "<div id=\"toolbar\">hi</div>".into(),
                },
                HostCmd::ReplaceUrl {
                    url: "/?view=trades&side=BUY".into(),
                },
            ]
        );
        assert_eq!(subs.len(), 1);
    }
}
