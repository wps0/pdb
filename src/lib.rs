#![feature(portable_simd)]
pub mod encodings;
pub mod errors;
mod fileutils;
pub mod http;
pub mod metastore;
pub mod service;
pub mod storage;

mod pdb_proto {
    include!(concat!(env!("OUT_DIR"), "/pdb.rs"));
}
