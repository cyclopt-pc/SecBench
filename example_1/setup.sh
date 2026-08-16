#!/bin/sh
set -eu

# This runs while the gVisor command image is built, before measurement starts.
chmod -- 0700 ./c972bbb9eada1f861e8eb91b08f067f90d832461997f3a34d88f6d7d92739c45.elf
