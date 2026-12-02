use serde::{Deserialize, Serialize};
use std::{
    alloc::{Layout, alloc, dealloc, realloc},
    ffi::c_void,
    ptr, slice,
    sync::atomic::{AtomicIsize, Ordering},
};

const HEADER_SIZE: usize = std::mem::size_of::<usize>();
const REFCOUNT_STATIC_DATA: isize = 0;
const REFCOUNT_FRAME: isize = isize::MIN;
const SEAMLESS_SLICE_TAG: usize = 1;

// --- Roc 0.1.0 C-ABI runtime symbols (matches src/builtins/host_abi.zig ExternHostFns) ---

#[unsafe(no_mangle)]
pub unsafe extern "C" fn roc_alloc(length: usize, alignment: usize) -> *mut c_void {
    unsafe {
        let align = alignment.max(std::mem::align_of::<usize>()).next_power_of_two();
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
        let align = alignment.max(std::mem::align_of::<usize>()).next_power_of_two();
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
        let align = alignment.max(std::mem::align_of::<usize>()).next_power_of_two();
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

/// C-ABI layout for Roc 0.1.0 `List(U8)` (matches `src/builtins/list.zig` `RocList`).
#[repr(C)]
pub struct RocList {
    bytes: *mut u8,
    length: usize,
    capacity_or_alloc_ptr: usize,
}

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
        let ptr_width = std::mem::size_of::<usize>();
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
        let ptr_width = std::mem::size_of::<usize>();
        unsafe {
            let rc_ptr = alloc_data_ptr.sub(ptr_width) as *mut AtomicIsize;
            let rc = (*rc_ptr).load(Ordering::Relaxed);
            if rc == REFCOUNT_STATIC_DATA || rc == REFCOUNT_FRAME {
                return;
            }
            let prev = (*rc_ptr).fetch_sub(1, Ordering::AcqRel);
            if prev == 1 {
                roc_dealloc(rc_ptr as *mut c_void, std::mem::align_of::<usize>());
            }
        }
    }
}

#[cfg(not(test))]
unsafe extern "C" {
    fn roc_step(req: RocList) -> RocList;
}

#[cfg(test)]
unsafe extern "C" fn roc_step(req: RocList) -> RocList {
    req.free_owned();
    RocList::from_bytes(br#"{"next_state_b64":"{}","cmds":[]}"#)
}

#[derive(Serialize)]
struct StepRequest<'a> {
    state_b64: String,
    event: HostEvent<'a>,
}

#[derive(Serialize)]
#[serde(tag = "type")]
pub enum HostEvent<'a> {
    HttpAction { path: &'a str, signals_json: &'a str },
    TicketMinted { ticket: &'a str },
}

#[derive(Debug, Deserialize)]
pub struct StepResponse {
    pub next_state_b64: String,
    pub cmds: Vec<HostCmd>,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type")]
pub enum HostCmd {
    MintFlightTicket { dataset: String, filter: String },
    PatchElements { selector: String, html: String },
}

pub fn step_tea(state_b64: &str, event: HostEvent<'_>) -> anyhow::Result<StepResponse> {
    let req_bytes = serde_json::to_vec(&StepRequest {
        state_b64: state_b64.to_owned(),
        event,
    })?;

    // Ownership of `req_list` transfers to `roc_step`; Roc decrefs it.
    let req_list = RocList::from_bytes(&req_bytes);
    let resp_list = unsafe { roc_step(req_list) };

    let parsed = serde_json::from_slice::<StepResponse>(resp_list.as_slice());
    resp_list.free_owned();
    Ok(parsed?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roc_list_roundtrip_and_free() {
        let payload = b"hello roc 0.1.0";
        let list = RocList::from_bytes(payload);
        assert_eq!(list.as_slice(), payload);
        list.free_owned();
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
    fn step_tea_stub_parses_response() {
        let res = step_tea(
            "",
            HostEvent::HttpAction {
                path: "/init",
                signals_json: "{}",
            },
        )
        .expect("step_tea should succeed");
        assert_eq!(res.next_state_b64, "{}");
        assert!(res.cmds.is_empty());
    }
}
