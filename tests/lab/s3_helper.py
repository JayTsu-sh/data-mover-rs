#!/usr/bin/env python3
import argparse
import hashlib
import os
import xml.etree.ElementTree as ET
from collections import Counter
from contextlib import contextmanager
from functools import partial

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
    if model.name == "GetBucketVersioning":
        statuses = root.findall("{*}Status")
        if len(statuses) > 1 or any(s.text not in ("Enabled", "Suspended") for s in statuses):
            raise InvalidListing
    else:
        # Botocore drops fields outside the operation model (e.g. Name on
        # MPU responses). Check every bucket echo before trusting the page.
        # Prefix may be URL-encoded, so compare its SDK-decoded value in read_listing.
        for field in ("Bucket", "Name", "Prefix"):
            echoes = root.findall("{*}" + field)
            if not echoes:
                continue
            if len(echoes) != 1 or len(echoes[0]):
                raise InvalidListing("response scope mismatch")
            if field == "Prefix":
                if field not in kwargs["parsed"]:
                    raise InvalidListing("response scope mismatch")
            elif echoes[0].text != bucket:
                raise InvalidListing("response scope mismatch")
        flags = root.findall("{*}IsTruncated")
        if len(flags) != 1 or flags[0].text not in ("true", "false"):
            raise InvalidListing


@contextmanager
def cleanup_attempt(failures, operation):
    # Keep diagnostics bounded and omit service messages, which may contain credentials.
    try:
        yield
    except InvalidListing as error:
        failures[f"{operation} {str(error) or 'invalid response'}"] += 1
    except SERVICE_ERRORS as error:
        failures[f"{operation} ({type(error).__name__})"] += 1


def read_listing(listing, bucket, prefix, **options):
    try:
        page = listing(Bucket=bucket, Prefix=prefix, **options)
    except (ValueError, OverflowError) as error:
        # Botocore can fail on numbers and timestamps before its after-call hook.
        raise InvalidListing("invalid response field") from error
    # Some compatible endpoints omit echoes (notably Prefix for empty MPU
    # listings). Any echoes supplied must match this request, even on empty pages.
    if (page.get("Name", bucket) != bucket or page.get("Bucket", bucket) != bucket
            or page.get("Prefix", prefix) != prefix):
        raise InvalidListing("response scope mismatch")
    return page


def checked_items(page, prefix, fields):
    if type(page.get("IsTruncated")) is not bool or page.get("CommonPrefixes"):
        raise InvalidListing
    items = []
    for field in fields:
        entries = page.get(field, [])
        if not isinstance(entries, list):
            raise InvalidListing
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
            items.append(record)
    if page.get("KeyCount", len(items)) != len(items):
        raise InvalidListing
    return items


def cleanup_pages(listing, bucket, prefix, fields, marker_names):
    page = read_listing(listing, bucket, prefix)
    seen = set()
    while True:
        items = checked_items(page, prefix, fields)
        if not page["IsTruncated"]:
            yield items
            return
        markers = {name: page["Next" + name] for name in marker_names if page.get("Next" + name)}
        if marker_names[0] not in markers or any(not isinstance(v, str) for v in markers.values()):
            raise InvalidListing
        cursor = tuple(markers.items())
        if cursor in seen:
            raise InvalidListing("listing did not advance")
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
    for uploads in cleanup_pages(s3.list_multipart_uploads, bucket, prefix,
                                 ("Uploads",), ("KeyMarker", "UploadIdMarker")):
        for upload in uploads:
            with cleanup_attempt(failures, "abort upload"):
                s3.abort_multipart_upload(Bucket=bucket, **upload)


def delete_objects(s3, args, failures, versioned):
    if versioned:
        listing = s3.list_object_versions
        fields, markers = ("Versions", "DeleteMarkers"), ("KeyMarker", "VersionIdMarker")
    else:
        listing = s3.list_objects_v2
        fields, markers = ("Contents",), ("ContinuationToken",)
    for objects in cleanup_pages(listing, args.bucket, args.prefix, fields, markers):
        if args.single_delete:
            for item in objects:
                with cleanup_attempt(failures, "delete object"):
                    s3.delete_object(Bucket=args.bucket, **item)
        elif objects:
            with cleanup_attempt(failures, "bulk delete"):
                response = s3.delete_objects(Bucket=args.bucket, Delete={"Objects": objects})
                if response.get("Errors"):
                    failures["bulk deletion reported object errors"] += len(response["Errors"])


def verify_empty(page, prefix, fields, label, failures):
    if checked_items(page, prefix, fields) or page["IsTruncated"]:
        failures[f"S3 test prefix still contains {label}"] += 1


def cleanup_prefix(s3, args):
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
            status = s3.get_bucket_versioning(Bucket=args.bucket).get("Status")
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
