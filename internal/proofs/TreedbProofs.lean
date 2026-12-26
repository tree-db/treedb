/-
  TreeDB Machine-Checked Protocol Model Proofs (Zero External Dependencies)
  =========================================================================
  Pure Lean 4 core (no Mathlib, zero unproven obligations, zero custom axioms).

  Root library re-export importing all proof submodules:
    - `TreedbProofs.CommandWAL`     : Command WAL V2 recovery, durable horizon, torn-tail & gap/duplicate rejection
    - `TreedbProofs.CapsuleStoreID` : V6 Primary Capsule A/B selection & StoreID replay admission
    - `TreedbProofs.COWFrontiers`   : COW cached cut frontier partial order & prefix retirement
    - `TreedbProofs.CRC`            : GF(2) IEEE 802.3 CRC-32 zero-gap & combine algebra
    - `TreedbProofs.Contracts`           : Dependency fencing, snapshot retention & observed swizzle guard
    - `TreedbProofs.CrashProtocol`       : Integrated crash-recovery protocol scaffold
    - `TreedbProofs.CompactionLiveness`  : Background compaction scheduler anti-starvation & bounded-progress liveness
    - `TreedbProofs.TwigFrontiers`       : Height-1 Twig-Log delta overlay, chronological folding, binary search & drain equivalence
    - `TreedbProofs.OracleJSON`          : Zero-dependency minimal JSON AST, parser & serializer
-/

import TreedbProofs.OracleJSON
import TreedbProofs.CommandWAL
import TreedbProofs.CapsuleStoreID
import TreedbProofs.COWFrontiers
import TreedbProofs.CRC
import TreedbProofs.Contracts
import TreedbProofs.CrashProtocol
import TreedbProofs.CompactionLiveness
import TreedbProofs.TwigFrontiers
