//! Process CPU time and resident memory on macOS, from libproc.

use std::mem::MaybeUninit;

use super::Sample;

pub(super) fn read(pid: u32) -> Option<Sample> {
    let pid = i32::try_from(pid).ok()?;
    let mut info = MaybeUninit::<libc::rusage_info_v0>::uninit();
    // SAFETY: RUSAGE_INFO_V0 writes a rusage_info_v0 to this aligned, writable buffer on success.
    if unsafe { libc::proc_pid_rusage(pid, libc::RUSAGE_INFO_V0, info.as_mut_ptr().cast()) } != 0 {
        return None;
    }
    // SAFETY: the successful call initialized the structure.
    let info = unsafe { info.assume_init() };
    Some(Sample {
        born: info.ri_proc_start_abstime,
        cpu: (info.ri_user_time as f64 + info.ri_system_time as f64) / 1e9,
        rss: info.ri_resident_size,
    })
}
