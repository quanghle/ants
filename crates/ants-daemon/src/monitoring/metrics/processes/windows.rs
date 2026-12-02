//! Process CPU time and working set on Windows, from a single process handle.

use std::mem::size_of;
use std::os::windows::io::{AsRawHandle as _, FromRawHandle as _, OwnedHandle};

use windows_sys::Win32::Foundation::FILETIME;
use windows_sys::Win32::System::ProcessStatus::{K32GetProcessMemoryInfo, PROCESS_MEMORY_COUNTERS};
use windows_sys::Win32::System::Threading::{GetProcessTimes, OpenProcess, PROCESS_QUERY_LIMITED_INFORMATION};

use super::Sample;

pub(super) fn read(pid: u32) -> Option<Sample> {
    // SAFETY: OpenProcess returns an owned handle on success, null on failure.
    let raw = unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid) };
    if raw.is_null() {
        return None;
    }
    // SAFETY: this is the non-null handle just opened, transferred to its only owner.
    let handle = unsafe { OwnedHandle::from_raw_handle(raw) };
    let memory_size = size_of::<PROCESS_MEMORY_COUNTERS>() as u32;
    let mut memory = PROCESS_MEMORY_COUNTERS { cb: memory_size, ..Default::default() };
    let mut born = FILETIME::default();
    let mut exited = FILETIME::default();
    let mut system = FILETIME::default();
    let mut user = FILETIME::default();
    // SAFETY: the handle is open, and each output points to storage of the size and type the API expects.
    if unsafe {
        GetProcessTimes(handle.as_raw_handle(), &mut born, &mut exited, &mut system, &mut user) == 0
            || K32GetProcessMemoryInfo(handle.as_raw_handle(), &mut memory, memory_size) == 0
    } {
        return None;
    }
    let units = |time: FILETIME| (u64::from(time.dwHighDateTime) << 32) | u64::from(time.dwLowDateTime);
    Some(Sample {
        born: units(born),
        cpu: (units(user) as f64 + units(system) as f64) / 1e7,
        rss: memory.WorkingSetSize as u64,
    })
}
