pub mod exchangefeed {
    pub mod v1 {
        tonic::include_proto!("exchangefeed.v1");
    }

    pub mod internal {
        pub mod v1 {
            tonic::include_proto!("exchangefeed.internal.v1");
        }
    }
}

pub use exchangefeed::internal::v1 as internal;
pub use exchangefeed::v1 as public;
