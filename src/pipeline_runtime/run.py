"""The generic executor — part 1 § 3.

Contains no table names, no column lists, no SQL, and no domain logic of any
kind: everything that differs between pipelines already lives in the descriptor.
What is left is dispatch, and dispatch does not grow when a domain adds a
product. Every descriptor across every domain runs through this file.
"""

from __future__ import annotations

import logging
from pathlib import Path

from . import backends, catalog, policy
from .descriptor import Descriptor, OnFailure, quarantined
from .emit import dataset_naming, emit
from .errors import (
    PipelineError,
    PublishBlocked,
    SchemaDrift,
    UnknownKind,
)
from .expectations import Validation, load_suite, validate

# Parsing lives in `pins`, on the base install, so that finding a table's
# readers needs no execution stack. `load` is re-exported because callers have
# always imported it from the executor.
from .pins import as_v1, load, parse  # noqa: F401
from .trace import Trace, rows

log = logging.getLogger(__name__)


def _dispatch(registry: dict, name: str, kind: str):
    if (fn := registry.get(kind)) is None:
        raise UnknownKind(name, kind, known=sorted(registry))
    return fn


def run(descriptor_path: Path, run_id: str, trace: Trace | None = None) -> None:
    """Entry point. Guarantees exactly one terminal event per run."""
    # Before anything is read, and outside the `try` below, because a FAIL event
    # for a misconfigured naming would itself carry the half-formed names (#20).
    # It escapes the way UnknownApiVersion does: no event can be named yet.
    dataset_naming()
    declared = parse(descriptor_path)  # UnknownApiVersion escapes — see below
    pipeline = as_v1(declared)
    trace = trace or Trace(run_id)
    trace(
        "descriptor",
        f"{pipeline.metadata.name} ({pipeline.metadata.domain})",
        f"apiVersion {declared.apiVersion.split('/')[-1]} OK",
    )
    # Filled by `execute` once the pin is checked, and read here if the run
    # dies afterwards. A failure that got as far as reading the source still
    # knows which release published what it read — a blocked publish is the
    # usual case — while one that died on drift leaves this empty, because it
    # read no version and the event must not claim otherwise.
    source: dict[str, catalog.Publication | None] = {}
    try:
        execute(pipeline, descriptor_path, descriptor_path.parents[1], run_id, trace, source)
    except PipelineError as exc:
        trace.failed(exc)
        emit(
            pipeline,
            descriptor_path,
            run_id,
            exc.result,
            status="FAIL",
            error=exc,
            source_publication=source.get("publication"),
        )
        raise


def execute(
    pipeline: Descriptor,
    descriptor_path: Path,
    domain_root: Path,
    run_id: str,
    trace: Trace,
    source: dict[str, catalog.Publication | None] | None = None,
) -> None:
    # Paths inside a descriptor (`sql/…`, `expectations/…`) are relative to the
    # domain root, not to the descriptor — descriptors sit in <domain>/pipelines/.
    backend = backends.load()

    # 1. source schema — resolved from the catalog, never hardcoded (§ 4)
    pinned = pipeline.source.schema_version
    try:
        schema = catalog.resolve(pipeline.source)
    except SchemaDrift as exc:
        # The mismatch gets its own trace line even though the run is about to
        # die, because "pinned v7, catalog v8" is the sentence the person
        # reading the log needs, and burying it inside the error text makes
        # them read the error to find out where it stopped.
        trace("schema", pipeline.source.fqn, f"pinned v{pinned}, catalog v{exc.found}")
        raise
    trace("schema", pipeline.source.fqn, f"pinned v{pinned}, catalog v{schema.version} OK")
    if source is not None:
        source["publication"] = schema.publication

    reader = _dispatch(backend.READERS, "READERS", pipeline.source.kind)
    frame = reader(pipeline.source, schema)
    trace("read", pipeline.source.kind, rows(len(frame)))

    # 2. the declared steps — the domain's SQL, in order
    for step in pipeline.steps:
        runner = _dispatch(backend.STEPS, "STEPS", step.kind)
        frame = runner(frame, step, domain_root)
        trace("step", f"{step.id:<21} ({step.kind})", rows(len(frame)))

    # 3. policy metadata — tag values resolved against the ontology (§ 6)
    tags = policy.resolve(pipeline.contract.lf_tags)
    trace("policy", " ".join(f"{k}={v}" for k, v in tags.items()), "resolved against ontology")

    # 4. the declared expectation suite — rules in, result out (§ 5)
    result: Validation = validate(frame, load_suite(domain_root / pipeline.expectations.suite))
    trace("expect", pipeline.expectations.suite.split("/")[-1].removesuffix(".yml"), result.summary)

    writer = _dispatch(backend.WRITERS, "WRITERS", pipeline.target.kind)

    # What the run actually saw, for the schema facets on the event. Reported
    # from the catalog and the frame rather than from the descriptor, so a
    # mismatch between declaration and reality shows up instead of being echoed.
    # Both sides in the catalog's type names, so an input and the output it fed
    # can be compared column for column (#7).
    source_tags = catalog.tags_for(pipeline.source)
    if "domain" not in source_tags:
        # The input's lineage namespace is the domain that owns the table, and
        # the catalog's `domain` tag is the record of that. Without it the run
        # can only name its own domain, which splits the table's lineage if a
        # second domain reads it — so say so where someone will see it.
        trace(
            "lineage",
            pipeline.source.fqn,
            f"no domain tag in the catalog; attributed to {pipeline.metadata.domain}",
        )
    shapes = dict(
        source_columns=[(c.name, c.type) for c in schema.columns],
        target_columns=catalog.frame_columns(frame),
        # Which application release published the version that was read. The
        # catalog answered this when the pin was checked; carrying it outward
        # is what extends the provenance chain past the pipeline's own commit.
        source_publication=schema.publication,
        # Classification, from the authority for each side: the contract for
        # what this run publishes, the catalog for what it read (#3).
        tags=tags,
        source_tags=source_tags,
    )

    if not result.success:
        match pipeline.expectations.on_failure:
            case OnFailure.BLOCK_PUBLISH:
                raise PublishBlocked(pipeline.metadata.name, result)
            case OnFailure.QUARANTINE:
                target = quarantined(pipeline.target)
                mode = writer(frame, target, tags)
                trace("write", target.fqn, f"{pipeline.target.kind}, quarantined")
                emit(
                    pipeline,
                    descriptor_path,
                    run_id,
                    result,
                    status="QUARANTINED",
                    write_mode=mode,
                    **shapes,
                )
                trace("emit", "QUARANTINED → lineage adapter", "inputs=1 outputs=1")
                return
            case OnFailure.WARN:
                log.warning("%s: %s", pipeline.metadata.name, result.summary)
                trace("warn", pipeline.metadata.name, result.summary)

    # 5. write, carrying the contract
    # The writer reports what it did to whatever was already there, which is
    # what lets the event say the contents were replaced (#15).
    mode = writer(frame, pipeline.target, tags)
    keys = len(pipeline.target.partition_by)
    trace(
        "write",
        pipeline.target.fqn,
        f"{pipeline.target.kind}, {keys} partition key{'' if keys == 1 else 's'}",
    )
    emit(pipeline, descriptor_path, run_id, result, status="COMPLETE", write_mode=mode, **shapes)
    trace("emit", "COMPLETE → lineage adapter", "inputs=1 outputs=1")
