fn main() {
    println!("cargo:rerun-if-changed=src/search/xapian_bridge.cc");
    let xapian = pkg_config::Config::new()
        .atleast_version("1.4")
        .cargo_metadata(false)
        .probe("xapian-core")
        .expect("Xapian headers and library are required (install libxapian-dev or xapian-core and pkg-config)");
    cc::Build::new()
        .cpp(true)
        .std("c++17")
        .includes(&xapian.include_paths)
        .file("src/search/xapian_bridge.cc")
        .compile("matrix_xapian");
    for path in xapian.link_paths {
        println!("cargo:rustc-link-search=native={}", path.display());
    }
    for library in xapian.libs {
        println!("cargo:rustc-link-lib={library}");
    }
}
