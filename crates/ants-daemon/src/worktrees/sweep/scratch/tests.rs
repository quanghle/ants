//! Marker and candidate discovery for scratch Cargo targets: naming, links and read-only files.

use super::*;

#[test]
fn hash_matches_posix_cksum() {
    assert_eq!(hash(Path::new("/checkout")), 0xf0c5_b39f);
    assert_eq!(hash(Path::new("123456789")), 0x377a_6011);
}

#[test]
fn marker_names_the_checkout_and_child_and_never_follows_links() {
    let base = ants_test_support::scratch_dir("scratch-markers").canonicalize().unwrap();
    let root = base.join("targets");
    let checkout = base.join("checkout");
    std::fs::create_dir_all(&checkout).unwrap();
    let target = root.join(format!("checkout-{:08x}", hash(&checkout)));
    std::fs::create_dir_all(&target).unwrap();
    let marker = target.join(MARKER);
    std::fs::write(&marker, format!("{}\n", checkout.display())).unwrap();
    assert_eq!(super::checkout(&target).unwrap(), Some(checkout.clone()));
    std::fs::write(&marker, format!("{}\n\n", checkout.display())).unwrap();
    assert_eq!(super::checkout(&target).unwrap(), None);
    std::fs::write(&marker, "/wrong\n").unwrap();
    assert_eq!(super::checkout(&target).unwrap(), None);
    std::fs::write(&marker, format!("{}\n", checkout.display())).unwrap();
    assert!(
        targets(&root).unwrap().iter().any(|found| found.path == target),
        "a marker-only interrupted deletion is eligible"
    );
    std::fs::write(target.join("other"), "not a marker-only interruption").unwrap();
    assert!(targets(&root).unwrap().is_empty(), "a child without Cargo's tag and with other entries is not eligible");
    std::fs::remove_file(target.join("other")).unwrap();
    #[cfg(unix)]
    {
        std::fs::remove_file(&marker).unwrap();
        std::os::unix::fs::symlink(checkout.join("missing"), &marker).unwrap();
        assert_eq!(super::checkout(&target).unwrap(), None);
    }
    std::fs::remove_dir_all(base).unwrap();
}

#[test]
fn interrupted_cleanup_keeps_the_marker_until_all_outputs_are_gone() {
    let base = ants_test_support::scratch_dir("scratch-interrupted").canonicalize().unwrap();
    let checkout = base.join("checkout");
    let target = base.join(format!("checkout-{:08x}", hash(&checkout)));
    std::fs::create_dir_all(&checkout).unwrap();
    std::fs::create_dir_all(&target).unwrap();
    std::fs::write(target.join(MARKER), format!("{}\n", checkout.display())).unwrap();
    std::fs::write(target.join("CACHEDIR.TAG"), "Signature: 8a477f597d28d172789f06886806bc55\n").unwrap();
    std::fs::write(target.join("first"), "first").unwrap();
    std::fs::write(target.join("second"), "second").unwrap();
    assert!(
        disk::remove_build_entries(&target, Some(MARKER), |path| {
            std::fs::remove_file(path)?;
            Err(io::Error::other("interrupted"))
        })
        .is_err()
    );
    assert!(target.join(MARKER).is_file() && target.join("CACHEDIR.TAG").is_file());
    assert!(targets(&base).unwrap().iter().any(|found| found.path == target));
    disk::remove_build_entries(&target, Some(MARKER), |path| std::fs::remove_file(path)).unwrap();
    assert!(target.join(MARKER).is_file() && target.join("CACHEDIR.TAG").is_file());
    assert!(delete(&target, std::time::Duration::ZERO, || Ok(false)).unwrap());
    assert!(!target.exists());
    std::fs::remove_dir_all(base).unwrap();
}

#[test]
fn gone_checkouts_are_only_missing_paths_and_keep_marker_validation() {
    let base = ants_test_support::scratch_dir("scratch-gone-marker").canonicalize().unwrap();
    let checkout = base.join("checkout");
    let target = base.join(format!("checkout-{:08x}", hash(&checkout)));
    std::fs::create_dir_all(&checkout).unwrap();
    std::fs::create_dir_all(&target).unwrap();
    std::fs::write(target.join(MARKER), format!("{}\n", checkout.display())).unwrap();
    std::fs::remove_dir(&checkout).unwrap();
    assert_eq!(checkout_present(&checkout).unwrap(), Some(Checkout::Gone));
    assert_eq!(super::checkout(&target).unwrap(), Some(checkout.clone()));
    assert!(marker_only(&target).unwrap());
    assert_eq!(targets(&base).unwrap()[0].checkout, checkout);
    assert!(valid(&base, &targets(&base).unwrap()[0]).unwrap());
    std::fs::write(&checkout, "a file replaced it").unwrap();
    assert_eq!(checkout_present(&checkout).unwrap(), None);
    assert_eq!(super::checkout(&target).unwrap(), None);
    assert!(!marker_only(&target).unwrap());
    assert!(targets(&base).unwrap().is_empty());
    std::fs::remove_file(&checkout).unwrap();
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(base.join("missing"), &checkout).unwrap();
        assert_eq!(checkout_present(&checkout).unwrap(), None);
        assert_eq!(super::checkout(&target).unwrap(), None);
        std::fs::remove_file(&checkout).unwrap();
        std::fs::write(&checkout, "parent is not a directory").unwrap();
        let nested = checkout.join("child");
        assert_eq!(checkout_present(&nested).unwrap_err().kind(), io::ErrorKind::NotADirectory);
    }
    std::fs::remove_dir_all(base).unwrap();
}
