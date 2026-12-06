#![feature(portable_simd)]
pub mod encodings;
pub mod errors;
mod fileutils;
pub mod http;
pub mod metastore;
pub mod queries;
pub mod service;
pub mod sql;
pub mod storage;
pub mod tables;

mod pdb_proto {
    include!(concat!(env!("OUT_DIR"), "/pdb.rs"));
}
