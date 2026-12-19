package sql

// Windows does not ship the IANA database. Installed programs may also
// have no Go toolchain, so keep SQL named zones and DST rules available.
import _ "time/tzdata"
