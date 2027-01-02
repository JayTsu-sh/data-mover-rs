#!/usr/bin/env python3
import argparse
import hashlib
import os
import re
import xml.etree.ElementTree as ET
from collections import Counter
from contextlib import contextmanager
from functools import partial
from urllib.parse import unquote

import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError
from botocore.parsers import ResponseParserError


def client(endpoint: str):
    endpoint_url = endpoint if "://" in endpoint else f"http://{endpoint}:9000"
    return boto3.client(
        "s3",
        endpoint_url=endpoint_url,
        aws_access_key_id=os.environ["LAB_S3_ACCESS_KEY"],
        aws_secret_access_key=os.environ["LAB_S3_SECRET_KEY"],
        region_name="us-east-1",
        config=Config(s3={"addressing_style": "path"}, proxies={}),
    )


class InvalidListing(Exception):
    pass


SERVICE_ERRORS = (ClientError, BotoCoreError, OSError, ET.ParseError, ResponseParserError)


def scalar(parent, name, *, required=False, reason="invalid response field"):
    fields = parent.findall("{*}" + name)
    if not fields and not required:
        return None
    if len(fields) != 1 or len(fields[0]) or (required and not fields[0].text):
        raise InvalidListing(reason)
    return fields[0].text or ""


def check_key(raw, actual, encoding):
    # Botocore may replace malformed UTF-8 with U+FFFD or leave an encoded
    # field untouched. Only authorize the exact identity from the wire.
    if encoding == "url":
        if re.search(r"%(?![0-9A-Fa-f]{2})", raw):
            raise InvalidListing("invalid key escape")
        raw = unquote(raw, errors="strict")
    if raw != actual:
        raise InvalidListing("key decoding mismatch")


# Bound cycle detection per lab prefix, even when every page has a new opaque token.
MAX_LISTING_PAGES = 1024
LISTING_MARKERS = {
    ("Contents",): ("ContinuationToken",),
    ("Versions", "DeleteMarkers"): ("KeyMarker", "VersionIdMarker"),
    ("Uploads",): ("KeyMarker", "UploadIdMarker"),
}
CURSOR_FIELDS = {name for names in LISTING_MARKERS.values() for name in names}

LISTING_ENTRIES = {
    "Contents": ("Contents", None),
    "Version": ("Versions", "VersionId"),
    "DeleteMarker": ("DeleteMarkers", "VersionId"),
    "Upload": ("Uploads", "UploadId"),
}
# ListObjects and ListObjectsV2 share the ListBucketResult root. The V2
# decoder silently discards V1 cursors, so check all unused controls on the wire.
UNUSED_LISTING_CONTROLS = ("Delimiter", "StartAfter", "Marker", "NextMarker")
ROOT_FIELDS = {
    *LISTING_ENTRIES, *UNUSED_LISTING_CONTROLS, *CURSOR_FIELDS, *("Next" + name for name in CURSOR_FIELDS),
    "EncodingType", "Bucket", "Name", "Prefix", "IsTruncated", "KeyCount", "MaxKeys", "MaxUploads",
}


def check_listing_structure(root):
    # Botocore and direct-child searches both silently skip wrapped records.
    # Allow extension metadata, but never let it hide listing evidence.
    for parent in root.iter():
        tag = parent.tag.rsplit("}", 1)[-1]
        for child in parent:
            field = child.tag.rsplit("}", 1)[-1]
            if field == "CommonPrefixes" or (field in ROOT_FIELDS and parent is not root):
                raise InvalidListing("misplaced listing field")
            if field in ("Key", "VersionId", "UploadId"):
                if tag not in LISTING_ENTRIES or field not in ("Key", LISTING_ENTRIES[tag][1]):
                    raise InvalidListing("misplaced entry identity")


def check_cursor_xml(root, parsed, encoding):
    # The SDK omits unmodeled fields. Validate both next and echoed markers
    # on the wire. Only key markers are URL-encoded, all IDs are opaque.
    for name in CURSOR_FIELDS:
        for field in (name, "Next" + name):
            value = scalar(root, field)
            if value is None:
                continue
            if name == "KeyMarker":
                check_key(value, parsed.get(field), encoding)
            elif value != parsed.get(field):
                raise InvalidListing("invalid pagination marker")


def check_listing_xml(root, parsed, bucket):
    # The SDK drops unmodeled fields and can truncate mixed content to the
    # first text node. Validate structure before trusting decoded identifiers.
    check_listing_structure(root)
    # Only empty echoes are compatible with an unfiltered prefix listing.
    for field in UNUSED_LISTING_CONTROLS:
        if scalar(root, field):
            raise InvalidListing("response scope mismatch")
    encoding = scalar(root, "EncodingType")
    if encoding not in (None, "url"):
        raise InvalidListing("invalid encoding")
    for field in ("Bucket", "Name", "Prefix"):
        echo = scalar(root, field, reason="response scope mismatch")
        if echo is None:
            continue
        # read_listing compares the SDK-decoded prefix, which may be URL-encoded.
        if (field == "Prefix" and field not in parsed) or (field != "Prefix" and echo != bucket):
            raise InvalidListing("response scope mismatch")
        if field == "Prefix":
            check_key(echo, parsed[field], encoding)
    check_cursor_xml(root, parsed, encoding)
    if scalar(root, "IsTruncated", required=True) not in ("true", "false"):
        raise InvalidListing
    # SDK integer conversion also accepts non-wire forms such as 0_0.
    for name in ("KeyCount", "MaxKeys", "MaxUploads"):
        value = scalar(root, name)
        if value is not None and (not re.fullmatch("[0-9]+", value) or int(value) != parsed.get(name)):
            raise InvalidListing(f"invalid {name}")
    for tag, (field, identifier) in LISTING_ENTRIES.items():
        entries = root.findall("{*}" + tag)
        if len(entries) != len(parsed.get(field, [])):
            raise InvalidListing
        for entry, item in zip(entries, parsed.get(field, [])):
            if not isinstance(item, dict):
                raise InvalidListing
            check_key(scalar(entry, "Key", required=True), item.get("Key"), encoding)
            if identifier and scalar(entry, identifier, required=True) != item.get(identifier):
                raise InvalidListing("identifier mismatch")


def check_url_decode_inputs(parsed, **kwargs):
    # Operation-specific botocore handlers decode these strings before the
    # general after-call hook. The XML parser can return lists for repeated
    # scalar elements. Reject those before the decoder assumes a string.
    if parsed.get("EncodingType") != "url":
        return
    for name in ("Prefix", *UNUSED_LISTING_CONTROLS, "KeyMarker", "NextKeyMarker"):
        if name in parsed and not isinstance(parsed[name], str):
            raise InvalidListing("invalid encoded listing field")
    if parsed.get("CommonPrefixes"):
        raise InvalidListing
    for field in ("Contents", "Versions", "DeleteMarkers"):
        for item in parsed.get(field, []):
            if not isinstance(item, dict) or not isinstance(item.get("Key"), str):
                raise InvalidListing("invalid encoded key")


def check_cleanup_response(model, http_response, *, bucket, **kwargs):
    # Botocore can return only ResponseMetadata for a 200 HTML/empty body,
    # and decodes unexpected boolean text as False. An absent versioning
    # Status is meaningful only inside a real VersioningConfiguration.
    root_name = {
        "GetBucketVersioning": "VersioningConfiguration",
        "ListMultipartUploads": "ListMultipartUploadsResult",
        "ListObjectsV2": "ListBucketResult",
        "ListObjectVersions": "ListVersionsResult",
    }.get(model.name)
    if not root_name or http_response.status_code >= 300:
        return
    if http_response.status_code != 200:
        raise InvalidListing
    root = ET.fromstring(http_response.content)
    if root.tag.split("}")[-1] != root_name:
        raise InvalidListing
    # The SDK ignores error elements inside a successful response shape.
    # A partial response cannot establish bucket mode, scope or absence.
    if root.find(".//{*}Error") is not None:
        raise InvalidListing("error in cleanup evidence")
    if model.name == "GetBucketVersioning":
        # Only an empty configuration confirms a never-versioned bucket.
        # The SDK silently drops unrecognized and nested status fields.
        if root.attrib or (root.text or "").strip() or any((child.tail or "").strip() for child in root):
            raise InvalidListing
        status = scalar(root, "Status", required=len(root) > 0)
        if status not in (None, "Enabled", "Suspended") or status != kwargs["parsed"].get("Status"):
            raise InvalidListing
    else:
        check_listing_xml(root, kwargs["parsed"], bucket)


@contextmanager
def cleanup_attempt(failures, operation):
    # Keep diagnostics bounded and omit service messages, which may contain credentials.
    try:
        yield
    except InvalidListing as error:
        failures[f"{operation} {str(error) or 'invalid response'}"] += 1
    except SERVICE_ERRORS as error:
        failures[f"{operation} ({type(error).__name__})"] += 1


def cleanup_call(operation, **options):
    # Botocore can fail before after-call while decoding XML charsets,
    # numeric fields, timestamps or URL-encoded identities. Only translate
    # conversion failures at the SDK boundary, including mutation responses.
    try:
        return operation(**options)
    except (ValueError, OverflowError, LookupError, TypeError) as error:
        raise InvalidListing("invalid response field") from error


def read_listing(listing, bucket, prefix, **options):
    page = cleanup_call(listing, Bucket=bucket, Prefix=prefix, **options)
    # Some compatible endpoints omit echoes (notably Prefix for empty MPU
    # listings). Any echoes supplied must match this request, even on empty pages.
    if (page.get("Name", bucket) != bucket or page.get("Bucket", bucket) != bucket
            or page.get("Prefix", prefix) != prefix):
        raise InvalidListing("response scope mismatch")
    if any(name in page and page[name] != options.get(name, "") for name in CURSOR_FIELDS):
        raise InvalidListing("pagination marker echo mismatch")
    # A zero-capacity page cannot establish absence, even if it is not truncated.
    for name in ("MaxKeys", "MaxUploads"):
        if name in page:
            limit = page[name]
            if type(limit) is not int or limit < 1 or (name in options and limit != options[name]):
                raise InvalidListing("listing capacity mismatch")
    return page


def checked_page(page, prefix, fields):
    if type(page.get("IsTruncated")) is not bool or page.get("CommonPrefixes"):
        raise InvalidListing
    # Versions and delete markers share one MaxKeys budget.
    limit = page.get("MaxUploads" if fields == ("Uploads",) else "MaxKeys")
    # Validate the entire page against the identities sent to the mutation
    # API. Versions and delete markers share the same (key, version) space.
    identities = set()
    items = []
    for field in fields:
        entries = page.get(field, [])
        if not isinstance(entries, list):
            raise InvalidListing
        if limit is not None and len(items) + len(entries) > limit:
            raise InvalidListing("listing capacity exceeded")
        for item in entries:
            if not isinstance(item, dict) or not isinstance(item.get("Key"), str):
                raise InvalidListing
            if not item["Key"].startswith(prefix):
                raise InvalidListing("key outside the requested scope")
            record = {"Key": item["Key"]}
            if field != "Contents":
                identifier = "UploadId" if field == "Uploads" else "VersionId"
                if not isinstance(item.get(identifier), str) or not item[identifier]:
                    raise InvalidListing
                record[identifier] = item[identifier]
            identity = (record["Key"], record.get("VersionId"), record.get("UploadId"))
            if identity in identities:
                raise InvalidListing("duplicate listing identity")
            identities.add(identity)
            items.append(record)
    if page.get("KeyCount", len(items)) != len(items):
        raise InvalidListing
    names = LISTING_MARKERS[fields]
    markers = {}
    for name in names:
        value = page.get("Next" + name, "")
        if not isinstance(value, str):
            raise InvalidListing("invalid pagination marker")
        if value:
            markers[name] = value
    if page["IsTruncated"] != bool(markers) or (markers and names[0] not in markers):
        raise InvalidListing("inconsistent pagination")
    if "KeyMarker" in markers and not markers["KeyMarker"].startswith(prefix):
        raise InvalidListing("pagination key outside the requested scope")
    return items, markers


def cleanup_pages(listing, bucket, prefix, fields):
    page = read_listing(listing, bucket, prefix)
    seen = set()
    while True:
        items, markers = checked_page(page, prefix, fields)
        if not markers:
            yield items
            return
        # Marker order is fixed by LISTING_MARKERS. Keep fixed-size fingerprints
        # so large service-provided tokens cannot accumulate across pages.
        cursor = hashlib.sha256(repr(tuple(markers.items())).encode()).digest()
        if cursor in seen:
            raise InvalidListing("listing did not advance")
        if len(seen) + 1 >= MAX_LISTING_PAGES:
            raise InvalidListing("listing page limit exceeded")
        seen.add(cursor)
        # A version or upload marker may stop resolving once it is deleted.
        # Fetch one page ahead, keeping the confirmed page on partial failure.
        try:
            page = read_listing(listing, bucket, prefix, **markers)
        except SERVICE_ERRORS + (InvalidListing,):
            yield items
            raise
        yield items


def abort_uploads(s3, bucket, prefix, failures):
    for uploads in cleanup_pages(s3.list_multipart_uploads, bucket, prefix, ("Uploads",)):
        for upload in uploads:
            with cleanup_attempt(failures, "abort upload"):
                cleanup_call(s3.abort_multipart_upload, Bucket=bucket, **upload)


def delete_objects(s3, args, failures, versioned):
    if versioned:
        listing = s3.list_object_versions
        fields = ("Versions", "DeleteMarkers")
    else:
        listing = s3.list_objects_v2
        fields = ("Contents",)
    for objects in cleanup_pages(listing, args.bucket, args.prefix, fields):
        if args.single_delete:
            for item in objects:
                with cleanup_attempt(failures, "delete object"):
                    cleanup_call(s3.delete_object, Bucket=args.bucket, **item)
        elif objects:
            with cleanup_attempt(failures, "bulk delete"):
                response = cleanup_call(s3.delete_objects, Bucket=args.bucket, Delete={"Objects": objects})
                if response.get("Errors"):
                    failures["bulk deletion reported object errors"] += len(response["Errors"])


def verify_empty(page, prefix, fields, label, failures):
    items, markers = checked_page(page, prefix, fields)
    if items or markers:
        failures[f"S3 test prefix still contains {label}"] += 1


def cleanup_prefix(s3, args):
    for operation in ("ListObjectsV2", "ListObjectVersions"):
        s3.meta.events.register_first(f"after-call.s3.{operation}", check_url_decode_inputs)
    s3.meta.events.register("after-call.s3", partial(check_cleanup_response, bucket=args.bucket))
    failures = Counter()
    prefixes = [args.prefix, *(args.prefix + key for key in args.upload_key)]
    if args.command == "abort-multipart-prefix":
        for prefix in prefixes:
            with cleanup_attempt(failures, "list uploads"):
                abort_uploads(s3, args.bucket, prefix, failures)
    else:
        versioned = False
        with cleanup_attempt(failures, "list objects"):
            status = cleanup_call(s3.get_bucket_versioning, Bucket=args.bucket).get("Status")
            if status not in (None, "Enabled", "Suspended"):
                raise InvalidListing
            versioned = status is not None
            delete_objects(s3, args, failures, versioned)
        if versioned:
            with cleanup_attempt(failures, "verify versions"):
                page = read_listing(s3.list_object_versions, args.bucket, args.prefix, MaxKeys=1)
                verify_empty(page, args.prefix, ("Versions", "DeleteMarkers"), "versions or markers", failures)
        with cleanup_attempt(failures, "verify objects"):
            page = read_listing(s3.list_objects_v2, args.bucket, args.prefix, MaxKeys=1)
            verify_empty(page, args.prefix, ("Contents",), "objects", failures)
        for prefix in prefixes:
            with cleanup_attempt(failures, "verify uploads"):
                page = read_listing(s3.list_multipart_uploads, args.bucket, prefix, MaxUploads=1)
                verify_empty(page, prefix, ("Uploads",), "multipart uploads", failures)
    if failures:
        details = ", ".join(f"{reason}: {count}" for reason, count in failures.items())
        raise SystemExit(f"S3 cleanup failed: {details}")


parser = argparse.ArgumentParser()
parser.add_argument(
    "command",
    choices=[
        "ensure-bucket",
        "put",
        "put-file",
        "sha256",
        "size",
        "exists",
        "metadata",
        "delete-prefix",
        "abort-multipart-prefix",
    ],
)
parser.add_argument("--endpoint", required=True)
parser.add_argument("--bucket", required=True)
parser.add_argument("--key")
parser.add_argument("--prefix")
parser.add_argument("--single-delete", action="store_true")
parser.add_argument("--upload-key", action="append", default=[], help="MPU key relative to the run prefix")
parser.add_argument("--value")
parser.add_argument("--file")
parser.add_argument("--metadata-key")
args = parser.parse_args()
if args.command in ("delete-prefix", "abort-multipart-prefix"):
    if not args.prefix:
        parser.error("cleanup requires a nonempty prefix")
s3 = client(args.endpoint)

if args.command == "ensure-bucket":
    try:
        s3.head_bucket(Bucket=args.bucket)
    except Exception:
        s3.create_bucket(Bucket=args.bucket)
elif args.command == "put":
    s3.put_object(Bucket=args.bucket, Key=args.key, Body=args.value.encode())
elif args.command == "put-file":
    s3.upload_file(args.file, args.bucket, args.key)
elif args.command == "sha256":
    body = s3.get_object(Bucket=args.bucket, Key=args.key)["Body"].read()
    print(hashlib.sha256(body).hexdigest())
elif args.command == "size":
    print(s3.head_object(Bucket=args.bucket, Key=args.key)["ContentLength"])
elif args.command == "exists":
    try:
        s3.head_object(Bucket=args.bucket, Key=args.key)
    except ClientError as error:
        if error.response["Error"]["Code"] in ("404", "NoSuchKey", "NotFound"):
            raise SystemExit(1)
        raise
elif args.command == "metadata":
    value = s3.head_object(Bucket=args.bucket, Key=args.key)["Metadata"].get(
        args.metadata_key
    )
    if value is None:
        raise SystemExit(1)
    print(value)
else:
    cleanup_prefix(s3, args)
