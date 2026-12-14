# KOSync Onyx Companion

A standalone Android companion app for Onyx Boox devices that keeps the
stock Boox library's reading progress honest.

## Problem

Reader apps on Boox (Kobalt, KOReader, Readest) sync reading progress to
a KOSync server, but the stock Onyx Books library never learns it, so
its library shows no per-book percentage or reading status for anything
read outside NeoReader.

## Approach

The companion pulls progress from any standard KOSync server (the
KOReader sync protocol only — deliberately no vendor-native APIs, so it
works against any KOSync-compatible server, for any user), matches
server progress to local book files by the KOSync document hash, and
writes percentage/status into the Onyx library metadata store, the same
store the Onyx Progress Sync KOReader plugin writes via its companion
APK (reference clone in ./onyx-plugin, MIT, by Tukks — reference only,
not part of this project's tree).

Progress is reader-agnostic: whichever app pushed the place to the
KOSync server, the Boox library reflects it.

## Status

Viability investigation in progress — see VIABILITY.md (forthcoming)
for the protocol evidence, the Onyx write spec, risks, verdict, and
the first end-to-end milestone.

## Target

BOOX Go 7 first; any Android-based Onyx device in principle.
