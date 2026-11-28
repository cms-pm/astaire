"""Tests for src/collections/ai_dev_governance module."""

import json

import pytest

from src.collections.ai_dev_governance import (
    COLLECTION_CONFIG,
    COLLECTION_NAME,
    register_ai_dev_governance,
    scan_and_register,
)
from src.registry import get_collection, get_document, query_documents


class TestRegisterCollection:
    def test_creates_collection(self, db_conn):
        cid = register_ai_dev_governance(db_conn)
        assert len(cid) == 26
        col = get_collection(db_conn, COLLECTION_NAME)
        assert col is not None
        assert col["name"] == "ai-dev-governance"
        assert col["config"]["doc_types"] == COLLECTION_CONFIG["doc_types"]

    def test_idempotent(self, db_conn):
        cid1 = register_ai_dev_governance(db_conn)
        cid2 = register_ai_dev_governance(db_conn)
        assert cid1 == cid2

    def test_config_includes_lifecycle_stages(self, db_conn):
        register_ai_dev_governance(db_conn)
        col = get_collection(db_conn, COLLECTION_NAME)
        assert "ingest" in col["config"]["lifecycle_stages"]
        assert "release" in col["config"]["lifecycle_stages"]


class TestScanAndRegister:
    @pytest.fixture
    def gov_tree(self, tmp_path):
        """Create a minimal governance artifact tree for scanning."""
        # Pool question
        pq_dir = tmp_path / "docs" / "planning" / "pool_questions"
        pq_dir.mkdir(parents=True)
        (pq_dir / "phase-1-foundation.md").write_text("# Pool Questions Phase 1\n")

        # Scenarios
        scn_dir = tmp_path / "docs" / "planning" / "scenarios"
        scn_dir.mkdir(parents=True)
        (scn_dir / "SCN-1.1-01-ulid.feature").write_text("Feature: ULID\n")
        (scn_dir / "SCN-1.3-02-registration.feature").write_text("Feature: Registration\n")

        # Chunk plans
        chunk_dir = tmp_path / "docs" / "planning" / "chunks"
        chunk_dir.mkdir(parents=True)
        (chunk_dir / "chunk-1.1-utils.md").write_text("# Chunk 1.1\n")
        (chunk_dir / "chunk-1.3-registry.md").write_text("# Chunk 1.3\n")
        nested_chunk_dir = chunk_dir / "phase-7"
        nested_chunk_dir.mkdir()
        (nested_chunk_dir / "chunk-7.1.11b-two-lane-provisioning-contract.md").write_text("# Nested Chunk\n")

        # Sign-offs and traceability
        plan_dir = tmp_path / "docs" / "planning"
        (plan_dir / "signoffs.md").write_text("# Sign-offs\n")
        (plan_dir / "traceability.md").write_text("# Traceability\n")

        # Risk log
        (plan_dir / "phase-1-risks.md").write_text("# Phase 1 Risks\n")
        (plan_dir / "phase-8.3-risks.md").write_text("# Phase 8.3 Risks\n")

        # Evaluations
        eval_dir = plan_dir / "evaluations"
        eval_dir.mkdir()
        (eval_dir / "p10-and-cockpitvm-style-eval.md").write_text("# Eval\n")

        # Board artifacts
        board_dir = plan_dir / "board"
        board_dir.mkdir()
        (board_dir / "board-selection-dossier-2026-04-11.md").write_text("# Board Selection\n")
        (board_dir / "committee-review-packet-2026-04-11.md").write_text("# Packet\n")
        (board_dir / "committee-virtual-meeting-architecture-review-2026-04-11.md").write_text("# Meeting\n")
        members_dir = board_dir / "members"
        members_dir.mkdir()
        (members_dir / "BM-001.md").write_text("# Martin Kleppmann\n")
        (members_dir / "BM-007.md").write_text("# Andrej Karpathy\n")

        governance_board_dir = tmp_path / "docs" / "governance" / "board"
        governance_board_dir.mkdir(parents=True)
        (governance_board_dir / "2026-04-17-phase7-secure-transport-and-phase-posture-meeting-minutes.md").write_text("# Minutes\n")
        (governance_board_dir / "2026-04-17-phase7-secure-transport-and-phase-posture-review-packet.md").write_text("# Packet\n")
        (governance_board_dir / "2026-04-19-phase7-cockpitvm-startup-host-loop-followup-note.md").write_text("# Note\n")
        (governance_board_dir / "2026-04-23-phase7-1-11b-iam-ca-posture-and-provisioning-input-memo.md").write_text("# Memo\n")

        # Implementation plan
        impl_dir = tmp_path / "docs" / "plan"
        impl_dir.mkdir(parents=True)
        (impl_dir / "implementation-plan.md").write_text("# Implementation Plan\n")

        # Governance manifest
        (tmp_path / "governance.yaml").write_text("profile: strict-baseline\n")

        return tmp_path

    def test_scan_registers_all_artifacts(self, db_conn, gov_tree):
        register_ai_dev_governance(db_conn)
        results = scan_and_register(db_conn, gov_tree)
        assert len(results) >= 12  # at least the files we created

    def test_scan_skips_binary_and_non_utf8_files(self, db_conn, gov_tree):
        """A binary or non-UTF-8 file under a scanned planning path (e.g. a
        bench photo committed as evidence) must be skipped, not crash the
        whole collection scan."""
        evidence = gov_tree / "docs" / "planning" / "chunks" / "phase-9" / "evidence"
        evidence.mkdir(parents=True)
        (evidence / "bench-wiring.jpg").write_bytes(b"\xff\xd8\xff\xe0\x00\x10JFIF\x00\x01" + bytes(range(256)))
        (evidence / "latin1-notes.md").write_bytes("caf\xe9 r\xe9sum\xe9\n".encode("latin-1"))
        (evidence / "readme.md").write_text("# Evidence\n")
        register_ai_dev_governance(db_conn)

        results = scan_and_register(db_conn, gov_tree)

        paths = {r["file_path"] if isinstance(r, dict) else str(r) for r in results}
        rows = query_documents(db_conn, collection_name=COLLECTION_NAME)
        registered = {r["file_path"] for r in rows}
        assert not any(p.endswith("bench-wiring.jpg") for p in registered)
        assert not any(p.endswith("latin1-notes.md") for p in registered)
        assert any(p.endswith("evidence/readme.md") for p in registered)
        assert paths  # the scan itself completed

    def test_scan_skips_binary_board_artifact(self, db_conn, gov_tree):
        """The governance-board scan path must apply the same binary filter."""
        board = gov_tree / "docs" / "governance" / "board"
        (board / "2026-11-27-scan-photo-note.md").write_bytes(b"\xff\xd8\xff\xe0\x00JFIF" + bytes(range(128, 256)))
        register_ai_dev_governance(db_conn)

        scan_and_register(db_conn, gov_tree)

        registered = {r["file_path"] for r in query_documents(db_conn, collection_name=COLLECTION_NAME)}
        assert not any(p.endswith("scan-photo-note.md") for p in registered)
        assert any(p.endswith("phase-posture-meeting-minutes.md") for p in registered)

    def test_scan_assigns_correct_types(self, db_conn, gov_tree):
        register_ai_dev_governance(db_conn)
        scan_and_register(db_conn, gov_tree)

        gherkins = query_documents(db_conn, collection_name=COLLECTION_NAME, doc_type="gherkin")
        assert len(gherkins) == 2

        chunks = query_documents(db_conn, collection_name=COLLECTION_NAME, doc_type="chunk-plan")
        assert len(chunks) == 3

        manifests = query_documents(db_conn, collection_name=COLLECTION_NAME, doc_type="governance-manifest")
        assert len(manifests) == 1

        evaluations = query_documents(db_conn, collection_name=COLLECTION_NAME, doc_type="evaluation")
        assert len(evaluations) == 1

    def test_scan_extracts_external_ids(self, db_conn, gov_tree):
        register_ai_dev_governance(db_conn)
        scan_and_register(db_conn, gov_tree)

        gherkins = query_documents(db_conn, collection_name=COLLECTION_NAME, doc_type="gherkin")
        ext_ids = {d["external_id"] for d in gherkins}
        assert "SCN-1.1-01" in ext_ids
        assert "SCN-1.3-02" in ext_ids

    def test_scan_extracts_chunk_tags(self, db_conn, gov_tree):
        register_ai_dev_governance(db_conn)
        scan_and_register(db_conn, gov_tree)

        chunks = query_documents(db_conn, collection_name=COLLECTION_NAME, doc_type="chunk-plan")
        chunk_tags = set()
        for doc in chunks:
            if "chunk" in doc["tags"]:
                chunk_tags.update(doc["tags"]["chunk"])
        assert "1.1" in chunk_tags
        assert "1.3" in chunk_tags
        assert "7.1" in chunk_tags

    def test_scan_extracts_phase_tags(self, db_conn, gov_tree):
        register_ai_dev_governance(db_conn)
        scan_and_register(db_conn, gov_tree)

        risks = query_documents(db_conn, collection_name=COLLECTION_NAME, doc_type="risk-log")
        phases = set()
        for doc in risks:
            phases.update(doc["tags"].get("phase", []))
        assert "1" in phases
        assert "8.3" in phases

    def test_scan_is_idempotent(self, db_conn, gov_tree):
        register_ai_dev_governance(db_conn)
        r1 = scan_and_register(db_conn, gov_tree)
        r2 = scan_and_register(db_conn, gov_tree)
        assert len(r1) >= 12
        assert len(r2) == 0  # no new registrations

    def test_scan_sets_active_status(self, db_conn, gov_tree):
        register_ai_dev_governance(db_conn)
        results = scan_and_register(db_conn, gov_tree)
        for r in results:
            doc = get_document(db_conn, r["document_id"])
            assert doc["status"] == "active"

    def test_scan_without_collection_raises(self, db_conn, gov_tree):
        with pytest.raises(ValueError, match="does not exist"):
            scan_and_register(db_conn, gov_tree)

    def test_board_member_external_ids(self, db_conn, gov_tree):
        register_ai_dev_governance(db_conn)
        scan_and_register(db_conn, gov_tree)

        profiles = query_documents(db_conn, collection_name=COLLECTION_NAME, doc_type="board-member-profile")
        ext_ids = {d["external_id"] for d in profiles}
        assert "BM-001" in ext_ids
        assert "BM-007" in ext_ids

    def test_scan_registers_nested_chunk_plan(self, db_conn, gov_tree):
        register_ai_dev_governance(db_conn)
        scan_and_register(db_conn, gov_tree)

        docs = query_documents(db_conn, collection_name=COLLECTION_NAME, doc_type="chunk-plan")
        titles = {d["title"] for d in docs}
        assert "Chunk 7.1.11b Two Lane Provisioning Contract" in titles

    # ── test-card frontmatter promotion (chunk 8.1.3 sub-deliverable A) ────

    @pytest.fixture
    def card_tree(self, tmp_path):
        """Governance tree with three test-cards and one non-card sample of each
        affected doc_type, so the non-test-card regression assertion has real
        data to compare against."""
        # Three HiL test-cards
        cards_dir = tmp_path / "tests" / "cards"
        cards_dir.mkdir(parents=True)
        (cards_dir / "fleet-upload-hil-chain.md").write_text(
            "---\n"
            "id: fleet-upload-hil-chain\n"
            "schema_version: 1\n"
            "paradigm: hil\n"
            "purpose: Prove the chain.\n"
            "bench_profile: scripts/hil/profiles/stm32g474_phase6.json\n"
            "prerequisites:\n"
            "  - none\n"
            "---\n# Fleet Upload HiL Chain\n"
        )
        (cards_dir / "copilot-upload-claim-quiescence.md").write_text(
            "---\n"
            "id: copilot-upload-claim-quiescence\n"
            "schema_version: 1\n"
            "paradigm: hil\n"
            "purpose: Prove quiescence.\n"
            "---\n# Copilot Upload Claim Quiescence\n"
        )
        (cards_dir / "fleet-upload-execution-telemetry-proof.md").write_text(
            "---\n"
            "id: fleet-upload-execution-telemetry-proof\n"
            "schema_version: 1\n"
            "paradigm: hil\n"
            "purpose: Prove telemetry.\n"
            "---\n# Fleet Upload Execution Telemetry Proof\n"
        )
        golden_dir = cards_dir / "_golden"
        golden_dir.mkdir()
        (golden_dir / "fleet-upload-hil-chain.pyocd.sh").write_text(
            "# generated UTC: <redacted>\nset -euo pipefail\n"
        )

        # One sample each of doc_types we must NOT touch
        pq_dir = tmp_path / "docs" / "planning" / "pool_questions"
        pq_dir.mkdir(parents=True)
        (pq_dir / "phase-8-test-card-schema.md").write_text("# Q1\n")
        scn_dir = tmp_path / "docs" / "planning" / "scenarios"
        scn_dir.mkdir(parents=True)
        (scn_dir / "SCN-8.1-03-cli-readonly.feature").write_text("Feature: CLI\n")
        chunk_dir = tmp_path / "docs" / "planning" / "chunks"
        chunk_dir.mkdir(parents=True)
        (chunk_dir / "chunk-8.1.3-cli-readonly-surface.md").write_text("# Chunk 8.1.3\n")

        return tmp_path

    def test_test_card_id_tag_promoted(self, db_conn, card_tree):
        """P81-021-frontmatter-tags-promoted — id tag filter returns exactly one
        card, and its external_id matches the frontmatter id."""
        register_ai_dev_governance(db_conn)
        scan_and_register(db_conn, card_tree)

        rows = query_documents(
            db_conn,
            collection_name=COLLECTION_NAME,
            doc_type="test-card",
            tags={"id": "fleet-upload-hil-chain"},
        )
        assert len(rows) == 1
        assert rows[0]["external_id"] == "fleet-upload-hil-chain"
        assert rows[0]["file_path"].endswith("fleet-upload-hil-chain.md")

    def test_test_card_paradigm_tag_filters_to_three(self, db_conn, card_tree):
        """P81-021-paradigm-filter-works — paradigm=hil returns the three HiL
        cards and no others."""
        register_ai_dev_governance(db_conn)
        scan_and_register(db_conn, card_tree)

        rows = query_documents(
            db_conn,
            collection_name=COLLECTION_NAME,
            doc_type="test-card",
            tags={"paradigm": "hil"},
        )
        ids = {r["external_id"] for r in rows}
        assert ids == {
            "fleet-upload-hil-chain",
            "copilot-upload-claim-quiescence",
            "fleet-upload-execution-telemetry-proof",
        }

    def test_rescan_survives_card_turning_non_utf8(self, db_conn, card_tree):
        """The per-scan frontmatter refresh re-reads every registered card; a
        card that later turns non-UTF-8 must not abort the next scan."""
        register_ai_dev_governance(db_conn)
        scan_and_register(db_conn, card_tree)
        card = card_tree / "tests" / "cards" / "fleet-upload-hil-chain.md"
        card.write_bytes(b"---\nid: caf\xe9\n---\n")

        scan_and_register(db_conn, card_tree)  # must not raise

    def test_test_card_goldens_are_not_registered(self, db_conn, card_tree):
        """Golden shell snapshots live under tests/cards but are generated
        evidence, not test-card documents."""
        register_ai_dev_governance(db_conn)
        scan_and_register(db_conn, card_tree)

        rows = query_documents(
            db_conn,
            collection_name=COLLECTION_NAME,
            doc_type="test-card",
        )
        paths = {r["file_path"] for r in rows}
        assert not any("_golden" in path.split("/") for path in paths)

    def test_non_test_card_tag_sets_unchanged(self, db_conn, card_tree):
        """P81-021-non-test-card-unchanged — chunk-plan, gherkin, and
        pool-question docs do not gain id/paradigm tags from frontmatter
        promotion (the promotion path is gated on doc_type == 'test-card')."""
        register_ai_dev_governance(db_conn)
        scan_and_register(db_conn, card_tree)

        for sample_doc_type in ("chunk-plan", "gherkin", "pool-question"):
            docs = query_documents(
                db_conn, collection_name=COLLECTION_NAME, doc_type=sample_doc_type
            )
            assert len(docs) == 1, sample_doc_type
            tag_keys = set(docs[0]["tags"].keys())
            assert "id" not in tag_keys, sample_doc_type
            assert "paradigm" not in tag_keys, sample_doc_type

    def test_test_card_frontmatter_with_no_id_skipped(self, db_conn, tmp_path):
        """A malformed card (frontmatter present but no id) registers but
        carries no id tag — fail-soft, not fail-closed."""
        cards_dir = tmp_path / "tests" / "cards"
        cards_dir.mkdir(parents=True)
        (cards_dir / "broken.md").write_text(
            "---\nparadigm: hil\nschema_version: 1\n---\n# broken\n"
        )
        register_ai_dev_governance(db_conn)
        scan_and_register(db_conn, tmp_path)
        rows = query_documents(
            db_conn, collection_name=COLLECTION_NAME, doc_type="test-card"
        )
        assert len(rows) == 1
        assert "id" not in rows[0]["tags"]
        # paradigm should still promote since it parsed cleanly
        assert rows[0]["tags"].get("paradigm") == ["hil"]

    def test_scan_registers_governance_board_artifacts(self, db_conn, gov_tree):
        register_ai_dev_governance(db_conn)
        scan_and_register(db_conn, gov_tree)

        packets = query_documents(db_conn, collection_name=COLLECTION_NAME, doc_type="board-packet")
        meetings = query_documents(db_conn, collection_name=COLLECTION_NAME, doc_type="meeting-record")
        decisions = query_documents(db_conn, collection_name=COLLECTION_NAME, doc_type="board-decision")
        handoffs = query_documents(db_conn, collection_name=COLLECTION_NAME, doc_type="implementation-handoff")

        packet_titles = {d["title"] for d in packets}
        meeting_titles = {d["title"] for d in meetings}
        decision_titles = {d["title"] for d in decisions}
        handoff_titles = {d["title"] for d in handoffs}

        assert "2026 04 17 Phase7 Secure Transport And Phase Posture Review Packet" in packet_titles
        assert "2026 04 17 Phase7 Secure Transport And Phase Posture Meeting Minutes" in meeting_titles
        assert "2026 04 19 Phase7 Cockpitvm Startup Host Loop Followup Note" in decision_titles
        assert "2026 04 23 Phase7 1 11b Iam Ca Posture And Provisioning Input Memo" in handoff_titles
