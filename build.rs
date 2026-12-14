use bindgen::callbacks::{FieldInfo, ParseCallbacks};
use std::{env, path::PathBuf};

#[derive(Debug)]
struct HeaderFeatures;

impl ParseCallbacks for HeaderFeatures {
    fn field_visibility(&self, field: FieldInfo<'_>) -> Option<bindgen::FieldVisibilityKind> {
        if let ("ibv_port_attr", "active_speed_ex") = (field.type_name, field.field_name) {
            println!("cargo:rustc-cfg=orbit_active_speed_ex");
        }
        None
    }
}

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rustc-check-cfg=cfg(orbit_active_speed_ex)");
    if env::var("CARGO_CFG_TARGET_OS").as_deref() != Ok("linux") {
        return;
    }
    let headers = if env::var_os("CARGO_FEATURE_CM").is_some() {
        "#include <infiniband/verbs.h>\n#include <rdma/rdma_cma.h>"
    } else {
        "#include <infiniband/verbs.h>"
    };
    let out = PathBuf::from(env::var_os("OUT_DIR").expect("Cargo sets OUT_DIR"));
    bindgen::Builder::default()
        .header_contents("orbit-rdma-abi.h", headers)
        .allowlist_type(
            "ibv_.*|_compat_ibv_port_attr|verbs_context|rdma_cm_id|rdma_addrinfo|rdma_conn_param|rdma_port_space",
        )
        .allowlist_var("IBV_.*|RAI_.*")
        .prepend_enum_name(false)
        .derive_default(true)
        .layout_tests(false)
        .generate_comments(false)
        .formatter(bindgen::Formatter::None)
        .parse_callbacks(Box::new(bindgen::CargoCallbacks::new()))
        .parse_callbacks(Box::new(HeaderFeatures))
        .generate()
        .expect("generate verbs ABI definitions from the installed headers")
        .write_to_file(out.join("verbs.rs"))
        .expect("write private verbs types");
}
