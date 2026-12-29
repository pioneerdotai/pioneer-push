#!/bin/sh
set -eu
: "${DATABASE_URL:?Use a migrated development database}"
sea-orm-cli generate entity --with-prelude none --compact-format --tables push_device,subscription,device_attempt,delivery,expo_attempt,rate_window,push_project --output-dir src/entity
cargo fmt --all
