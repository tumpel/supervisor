use super::restore;

#[test]
fn a_kept_disk_whose_resolver_file_points_into_the_last_box_gets_the_images_file_back() {
    let root = tempfile::tempdir().expect("a box root");
    let image = root.path().join("image.conf");
    let current = root.path().join("resolv.conf");
    std::fs::write(&image, "nameserver 1.1.1.1\n").expect("the image's file");
    std::os::unix::fs::symlink("run/systemd/resolve/stub-resolv.conf", &current).expect("the package's link");

    restore(&image, &current).expect("the file is restored");

    assert_eq!(
        std::fs::read_to_string(&current).expect("the resolver file reads"),
        "nameserver 1.1.1.1\n"
    );
}
