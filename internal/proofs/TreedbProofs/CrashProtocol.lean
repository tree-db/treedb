/-
  TreeDB Integrated Crash-Recovery Protocol Proofs (Scaffold)
  ===========================================================
  Reserved module for end-to-end crash-recovery composition across V6 primary
  capsules (`TreedbProofs.CapsuleStoreID`) and Command WAL V2 replay
  (`TreedbProofs.CommandWAL`).
-/

import TreedbProofs.CapsuleStoreID
import TreedbProofs.CommandWAL
import TreedbProofs.OracleJSON

namespace TreeDBProofs

def CrashProtocol.handleOracle (op : String) (_payload : OracleJSON.Json) : Except String OracleJSON.Json :=
  .error s!"unsupported crash_protocol op: {op}"

end TreeDBProofs
