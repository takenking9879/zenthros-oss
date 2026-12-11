# SPDX-License-Identifier: Apache-2.0

"""Your own bucket: where your calls and results live on a hub that keeps
none of them.

    $ zenthros store s3://my-bucket/zenthros      (or gs://my-bucket/zenthros)
    zenthros.set_store("s3://my-bucket/zenthros")

Set once, it is kept with your login (the zenconfig's current context: store,
store-region). This process writes each call there and reads each result
with your own credentials; the hub never sees them, nor the data.

gs://: your gcloud login here (gcloud auth application-default login), and
the machine's own role there: a VM of GCP whose service account reads the
bucket. No key leaves this computer. pip install "zenthros[gcs,seal]".

s3://: a job on one of your machines gets credentials for that bucket's prefix only:
minted here from yours (STS GetFederationToken with a policy for the prefix,
for the hours kept with the bucket: `zenthros store s3://... --hours N`, 1 to
36, 12 by default) or, when yours are already temporary (SSO, an assumed
role), yours as they are, until your session ends; sealed here to that
machine's key, so only its agent opens them. The hub cannot renew them (it
never has your credentials): the first call of a process says how long they
last, and a call whose timeout is longer is told so. A machine with a role of its own that reads the bucket needs none:
pass secrets={"AWS_ACCESS_KEY_ID": ...} yourself and nothing is minted.

Needs boto3 and cryptography: pip install "zenthros[s3,seal]".
"""

import base64
import hashlib
import json
import re
import sys
import time
import uuid
from dataclasses import dataclass
from pathlib import Path

from zenthros import console, errors
from zenthros.core.storage import GCS, GCS_KEY_ENV, kind_of

STORE_KEY = "store"
REGION_KEY = "store-region"
HOURS_KEY = "store-hours"
HOURS = 12
MAX_HOURS = 36
CREDENTIALS = ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN")
_URI = re.compile(r"(?:s3|gs)://([a-z0-9][a-z0-9._-]{1,61}[a-z0-9])(/[A-Za-z0-9!_.*'()/-]*)?")


@dataclass
class _Held:
    """Credentials this process gives machines for a bucket: until when they
    work (0: not known), whether they are your session's own, and until when
    they are handed out again without asking."""

    values: dict
    ends: float
    temporary: bool
    reuse_until: float


_minted = {}
# The buckets whose credentials' life this process said.
_told = set()


def parse(uri):
    """(bucket, prefix) of s3://bucket[/prefix] or gs://..., the prefix without
    slashes at either end."""
    match = _URI.fullmatch(str(uri or "").rstrip("/"))
    if not match:
        raise errors.ValidationError(f"{uri!r}: your bucket as s3://bucket/prefix or gs://bucket/prefix")
    return match.group(1), (match.group(2) or "").strip("/")


def _boto3():
    try:
        import boto3
    except ImportError:
        raise errors.ValidationError('your bucket needs boto3 here: pip install "zenthros[s3,seal]"') from None
    return boto3


def _gcs():
    try:
        from google.cloud import storage
    except ImportError:
        raise errors.ValidationError('a gs:// bucket needs google-cloud-storage here: pip install "zenthros[gcs]"') from None
    from google.auth import exceptions

    try:
        return storage.Client()
    except exceptions.DefaultCredentialsError:
        raise errors.ValidationError("a gs:// bucket needs your Google credentials here, and there are none: "
                                     "gcloud auth application-default login") from None


def _google(store):
    return kind_of(store) == GCS


def saved():
    """(store, region) kept with your login; ("", "") when none."""
    from zenthros import config

    try:
        context = config.load_context()
    except errors.ValidationError:
        return "", ""
    return str(context.get(STORE_KEY) or "").rstrip("/"), str(context.get(REGION_KEY) or "")


def kept_hours():
    """How long the credentials minted for your bucket's machines last, in
    whole hours: what `zenthros store s3://... --hours N` kept, else 12."""
    from zenthros import config

    try:
        context = config.load_context()
    except errors.ValidationError:
        return HOURS
    return int(context.get(HOURS_KEY) or HOURS)


def _checked_hours(hours):
    if hours is not None and (isinstance(hours, bool) or not isinstance(hours, int) or not 1 <= hours <= MAX_HOURS):
        raise errors.ValidationError(f"hours={hours!r}: how long your machines' credentials for the bucket last, "
                                     f"whole hours from 1 to {MAX_HOURS}")
    return hours


def blobs():
    """The store this process reads and writes your bucket with: your
    credentials, in the bucket's region when it is kept."""
    from zenthros.core.storage import GCSBlobStore, S3BlobStore

    kept, region = saved()
    if _google(kept):
        return GCSBlobStore(_gcs())
    return S3BlobStore(_boto3().client("s3", region_name=region) if region else None)


def set_store(uri, out=None, hours=None):
    """Keep uri (s3:// or gs://bucket/prefix) as where your calls and results
    go, once it answers: a small object is written, read back and removed
    with your credentials. Returns the store. uri=None forgets it. hours
    (s3:// only, 1 to 36, 12 when not given): how long the credentials a
    machine gets for it last, from each call that mints them."""
    from zenthros import config

    hours = _checked_hours(hours)
    if uri is None:
        kept = saved()[0]
        if _google(kept) and _job_account(kept)[1].exists():
            forget_job_key(kept)
        config.update_context({STORE_KEY: None, REGION_KEY: None, HOURS_KEY: None})
        console.show("✓ no bucket kept: calls use the hub's store, if it has one", out)
        return ""
    bucket, prefix = parse(uri)
    if _google(uri):
        if hours is not None:
            raise errors.ValidationError("hours= is for an s3:// bucket: a machine with no role gets a gs:// one's "
                                         "key of an account that reaches only its prefix, which does not end")
        store = f"gs://{bucket}" + (f"/{prefix}" if prefix else "")
        _probe_google(bucket, prefix, store)
        config.update_context({STORE_KEY: store, REGION_KEY: None, HOURS_KEY: None})
        console.show(f"✓ your bucket: {store}. Calls and results go there; the hub keeps none of them. A VM of GCP "
                     "reaches it with its service account; a host with no role gets a key that reaches only this prefix", out)
        print(lifecycle_advice(store), file=out or sys.stdout)
        _google_reach(bucket, store, out or sys.stdout)
        return store
    store = f"s3://{bucket}" + (f"/{prefix}" if prefix else "")
    s3 = _boto3().client("s3")
    try:
        region = s3.get_bucket_location(Bucket=bucket).get("LocationConstraint") or "us-east-1"
        probe = (f"{prefix}/" if prefix else "") + f".zenthros-probe-{uuid.uuid4().hex[:12]}"
        regional = _boto3().client("s3", region_name=region)
        regional.put_object(Bucket=bucket, Key=probe, Body=b"zenthros")
        regional.get_object(Bucket=bucket, Key=probe)["Body"].read()
        regional.delete_object(Bucket=bucket, Key=probe)
    except Exception as exc:  # noqa: BLE001 - boto3's errors: said in one line
        raise errors.ValidationError(f"{store} does not answer to your AWS credentials here: {_said(exc)}") from None
    config.update_context({STORE_KEY: store, REGION_KEY: region, HOURS_KEY: hours})
    console.show(f"✓ your bucket: {store} ({region}). Calls and results go there; the hub keeps none of them", out)
    print(lifecycle_advice(store), file=out or sys.stdout)
    found = _boto3().session.Session().get_credentials()
    if found.get_frozen_credentials().token:
        # credentials() cannot narrow these (GetFederationToken refuses them).
        print(f"  your AWS credentials here are temporary (SSO or a role): a machine gets them as they are, "
              f"for all they reach, not only {store}, {_until(_ends(found))}", file=out or sys.stdout)
    else:
        print(f"  a machine with no role of its own gets credentials for {store} only, that last "
              f"{hours or HOURS} h from the call that mints them (--hours N, 1 to {MAX_HOURS}, changes it)",
              file=out or sys.stdout)
    identities = _identities("aws")
    for identity, names in identities.items():
        print(f"  machines of {', '.join(names)} reach {store} as the instance profile {identity}: its role needs "
              "s3:GetObject, s3:PutObject, s3:DeleteObject and s3:ListBucket there (your keys here cannot see whether "
              "it has them)", file=out or sys.stdout)
    if identities:
        print(SHARED_IDENTITY, file=out or sys.stdout)
    return store


# The bucket's roles that let an identity read and write its objects.
GCS_OBJECT_ROLES = frozenset({"roles/storage.objectUser", "roles/storage.objectAdmin", "roles/storage.admin"})
SHARED_IDENTITY = ("  Templates of other Workspaces may share that identity: what it is given there, their jobs reach "
                   "too. An identity per Workspace keeps the bucket yours (the hub's admin sets it).")


def _identities(provider):
    """{identity: [template, ...]}: what the Workspace's templates of provider
    reach a bucket as (the API's identity: a service account, an instance
    profile); {} without a hub."""
    from zenthros import machines
    from zenthros.remote.options import hub_client, through_hub

    if not through_hub():
        return {}
    found = {}
    for name, template in sorted(machines._made(hub_client())[0].items()):
        if template.get("provider") == provider and template.get("identity"):
            found.setdefault(template["identity"], []).append(name)
    return found


def _google_reach(bucket, store, out):
    """Says each template whose machines reach store as an identity the
    bucket does not let in: checked with the person's key, the bucket
    answered, and the jobs there failed 403."""
    identities = _identities("gcp")
    if not identities:
        return
    try:
        bindings, why = _gcs().bucket(bucket).get_iam_policy(requested_policy_version=3).bindings, ""
    except Exception as exc:  # noqa: BLE001 - google's errors: said in one line
        bindings, why = None, _said(exc)
    said = False
    for identity, names in identities.items():
        member = f"serviceAccount:{identity}"
        if bindings is not None and any(member in b.get("members", ()) and b.get("role") in GCS_OBJECT_ROLES
                                        for b in bindings):
            continue
        grant = (f"gcloud storage buckets add-iam-policy-binding gs://{bucket} --member={member} "
                 "--role=roles/storage.objectUser")
        if bindings is None:
            print(f"  machines of {', '.join(names)} reach {store} as {identity}; whether the bucket lets it in could "
                  f"not be read here ({why}). If it does not: {grant}", file=out)
        else:
            print(f"  ✗ machines of {', '.join(names)} reach {store} as {identity}, and the bucket gives it no access "
                  "to its objects: their jobs fail there with 403, unless a role elsewhere gives it (the project, a "
                  f"group). To give it: {grant}", file=out)
        said = True
    if said:
        print(SHARED_IDENTITY, file=out)


def lifecycle_advice(store):
    """How to have store's bucket delete what upload= and large arguments
    leave under <store>/data/: a line the person runs. Zenthros changes no
    bucket's settings, and deletes nothing there itself."""
    from zenthros import upload

    bucket, prefix = parse(store)
    data, days = (f"{prefix}/" if prefix else "") + "data/", upload.LIFECYCLE_DAYS
    if _google(store):
        rule = json.dumps({"lifecycle": {"rule": [{"action": {"type": "Delete"},
                                                   "condition": {"age": days, "matchesPrefix": [data]}}]}})
        line = (f"echo '{rule}' > zenthros-lifecycle.json && "
                f"gcloud storage buckets update gs://{bucket} --lifecycle-file=zenthros-lifecycle.json")
    else:
        rule = json.dumps({"Rules": [{"ID": "zenthros-data", "Status": "Enabled", "Filter": {"Prefix": data},
                                      "Expiration": {"Days": days}}]})
        line = f"aws s3api put-bucket-lifecycle-configuration --bucket {bucket} --lifecycle-configuration '{rule}'"
    return (f"  What upload= and large arguments leave in {store}/data/ stays until a rule of the bucket deletes it. "
            f"To delete it after {days} days (a call sends again what is {upload.FRESH_DAYS} days old):\n"
            f"    {line}\n"
            "  That replaces the bucket's lifecycle rules: if it has its own, add this one to them.")


def _probe_google(bucket, prefix, store):
    client = _gcs()
    try:
        blob = client.bucket(bucket).blob((f"{prefix}/" if prefix else "") + f".zenthros-probe-{uuid.uuid4().hex[:12]}")
        blob.upload_from_string(b"zenthros")
        blob.download_as_bytes()
        blob.delete()
    except Exception as exc:  # noqa: BLE001 - google's errors: said in one line
        raise errors.ValidationError(f"{store} does not answer to your Google credentials here (gcloud auth "
                                     f"application-default login): {_said(exc)}") from None


def _said(exc):
    # botocore's response is a dict with its Error; google's is the HTTP
    # response, and its message is the exception's own.
    response = getattr(exc, "response", None)
    error = response.get("Error", {}) if isinstance(response, dict) else {}
    if error.get("Code"):
        return f"{error.get('Code')}: {error.get('Message', '')}".strip(": ")
    return str(exc).splitlines()[0] if str(exc) else type(exc).__name__


def policy(bucket, prefix):
    """The most a machine's credentials may do: objects under the prefix,
    and listing it."""
    objects = f"arn:aws:s3:::{bucket}/{prefix}/*" if prefix else f"arn:aws:s3:::{bucket}/*"
    listing = {"Effect": "Allow", "Action": "s3:ListBucket", "Resource": f"arn:aws:s3:::{bucket}"}
    if prefix:
        listing["Condition"] = {"StringLike": {"s3:prefix": [prefix, f"{prefix}/*"]}}
    return {"Version": "2012-10-17", "Statement": [
        {"Effect": "Allow", "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload"],
         "Resource": objects},
        listing,
    ]}


def _ends(found):
    """When botocore's credentials end (epoch seconds), 0 when it does not
    say (keys in the environment)."""
    expiry = getattr(found, "_expiry_time", None)
    return expiry.timestamp() if expiry is not None else 0


def _span(seconds):
    hours, minutes = divmod(max(int(seconds) // 60, 0), 60)
    return " ".join(part for part in (f"{hours} h" if hours else "", f"{minutes} min" if minutes or not hours else "") if part)


def _clock(epoch):
    same_day = time.localtime(epoch)[:3] == time.localtime()[:3]
    return time.strftime("%H:%M" if same_day else "%Y-%m-%d %H:%M", time.localtime(epoch))


def _until(ends):
    if not ends:
        return "until your session ends"
    return f"until {_clock(ends)} ({_span(ends - time.time())} left)"


def credentials(store, workspace="", need=0):
    """{AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_SESSION_TOKEN} for
    store's prefix: federated from long-term keys for the hours kept with the
    bucket, else the temporary ones this process holds. Kept in this process
    while they have an hour left, or need seconds (a call's timeout), more."""
    kept = _minted.get(store)
    if kept and time.time() < kept.reuse_until - need:
        return kept.values
    boto3 = _boto3()
    found = boto3.session.Session().get_credentials()
    if found is None:
        raise errors.ValidationError(f"no AWS credentials here to reach {store}: "
                                     "aws configure, aws sso login, or AWS_PROFILE")
    frozen = found.get_frozen_credentials()
    if frozen.token:
        # Already temporary: GetFederationToken refuses them. They end when
        # this session does, and so does the job's access.
        values = dict(zip(CREDENTIALS, (frozen.access_key, frozen.secret_key, frozen.token)))
        _minted[store] = _Held(values, _ends(found), True, time.time() + 60)
        return values
    bucket, prefix = parse(store)
    name = "zenthros-" + re.sub(r"[^\w+=,.@-]", "-", workspace or "calls")[:23]
    hours = kept_hours()
    try:
        token = boto3.client("sts").get_federation_token(Name=name, Policy=json.dumps(policy(bucket, prefix)),
                                                         DurationSeconds=hours * 3600)["Credentials"]
    except Exception as exc:  # noqa: BLE001
        raise errors.ValidationError(f"cannot mint credentials for {store} from yours (sts:GetFederationToken): "
                                     f"{_said(exc)}") from None
    values = dict(zip(CREDENTIALS, (token["AccessKeyId"], token["SecretAccessKey"], token["SessionToken"])))
    ends = time.time() + hours * 3600
    _minted[store] = _Held(values, ends, False, ends - 3600)
    return values


def _tell_life(store, timeout):
    """Say once per process how long the credentials a machine gets for
    store last, and for a call whose timeout is longer, that it outlives
    them: nothing renews them (the hub never has your credentials)."""
    held = _minted[store]
    if store not in _told:
        _told.add(store)
        if held.temporary:
            print(f"zenthros: your machine gets your AWS session's credentials as they are, for all they reach, "
                  f"{_until(held.ends)}", file=sys.stderr)
        else:
            print(f"zenthros: your machine's credentials for {store} last {_span(held.ends - time.time())}, "
                  f"until {_clock(held.ends)} (zenthros store {store} --hours N, 1 to {MAX_HOURS}, changes it)",
                  file=sys.stderr)
    if timeout and held.ends and timeout > held.ends - time.time():
        longer = ("sign in again for a longer session, or use long-term keys, which --hours sets" if held.temporary
                  else f"zenthros store {store} --hours N (up to {MAX_HOURS}) gives longer ones")
        print(f"zenthros: this call may run {_span(timeout)} (timeout=) and its machine's credentials for {store} "
              f"end in {_span(held.ends - time.time())}: after that it cannot save its checkpoints or its result "
              f"there. {longer}", file=sys.stderr)


def machine_access(store, backend, workspace="", no_role=False, timeout=None):
    """(env, secret sources) a job on backend needs for store: its region,
    and credentials for the prefix sealed to that machine's key, which last
    the call's timeout (seconds) if they can. A gs:// bucket: nothing where
    the machine's own role reaches it; with no_role, the key of an account
    that reaches only that prefix (job_key)."""
    if _google(store) and not no_role:
        return {}, []
    from zenthros import seal
    from zenthros.jobs import spec as S
    from zenthros.remote.options import _api_recipients

    if not seal.available():
        raise errors.ValidationError('your bucket needs cryptography here, to seal its credentials to the machine: '
                                     'pip install "zenthros[s3,seal]"')
    recipients = list(dict.fromkeys(_api_recipients("", backend) or []))
    env = {}
    kept, region = saved()
    if kept == store and region:
        env["AWS_REGION"] = region
    sources = []
    if _google(store):
        values = {GCS_KEY_ENV: job_key(store)}
    else:
        values = credentials(store, workspace, need=timeout or 0)
        _tell_life(store, timeout)
    for name, value in values.items():
        ciphertext = seal.seal(value.encode(), recipients)
        sources.append(S.SecretSource(
            type="encrypted-payload",
            encrypted_payload=S.EncryptedPayload(ciphertext=ciphertext, key_id=seal.key_id(recipients[0]),
                                                 recipients=recipients),
            materialization=S.Materialization(mode="env", env_name=name)))
    return env, sources


# How long a new account's permission takes to reach the bucket, at most.
_PERMISSION_WAIT = 180


def _job_account(store):
    """The account for store's machines: its id, and the file its key stays in."""
    from zenthros import config

    digest = hashlib.sha256(store.encode()).hexdigest()[:12]
    return f"zenthros-job-{digest}", Path(config.config_path()).parent / "gcs-job-keys" / f"{digest}.json"


def _iam(method, path, body=None):
    """An IAM API call with your Google credentials, or None for a 404. A 409 is
    what was asked already being there."""
    import google.auth
    from google.auth.transport.requests import AuthorizedSession

    session = AuthorizedSession(google.auth.default(scopes=["https://www.googleapis.com/auth/cloud-platform"])[0])
    answer = session.request(method, f"https://iam.googleapis.com/v1/{path}", json=body)
    if answer.status_code in (404, 409):
        return None
    if not answer.ok:
        raise errors.ValidationError(f"Google refused {method} {path} with your credentials ({answer.status_code}): making an "
                                     "account for hosts with no role needs roles/iam.serviceAccountAdmin and "
                                     "roles/iam.serviceAccountKeyAdmin on your project")
    return answer.json()


def _limit_to_prefix(client, bucket, prefix, email):
    """email may read, write and list under prefix only. A permission with a
    condition needs uniform bucket-level access."""
    found = client.bucket(bucket)
    found.reload()
    if not found.iam_configuration.uniform_bucket_level_access_enabled:
        raise errors.ValidationError(f"gs://{bucket} needs uniform access to limit a key to its prefix: "
                                     f"gcloud storage buckets update gs://{bucket} --uniform-bucket-level-access")
    objects = f"projects/_/buckets/{bucket}/objects/{prefix + '/' if prefix else ''}"
    binding = {"role": "roles/storage.objectAdmin", "members": {f"serviceAccount:{email}"},
               "condition": {"title": "zenthros-prefix", "expression":
                             f'resource.type == "storage.googleapis.com/Bucket" || resource.name.startsWith("{objects}")'}}
    policy = found.get_iam_policy(requested_policy_version=3)
    policy.version = 3
    if not any(f"serviceAccount:{email}" in item.get("members", ()) for item in policy.bindings):
        policy.bindings.append(binding)
        _once_it_exists(lambda: _granted(found, policy), email)


def _granted(found, policy):
    """The policy written, False while its new account does not exist for the
    bucket yet: a 400 that says so, the only one that passes."""
    from google.api_core.exceptions import BadRequest

    try:
        found.set_iam_policy(policy)
        return True
    except BadRequest as exc:
        if "does not exist" not in str(exc):
            raise
        return False


def _once_it_exists(attempt, email):
    """What attempt returns once a new account has reached it: an account just
    made takes up to a minute or two to exist for the rest of Google."""
    started = time.monotonic()
    while True:
        done = attempt()
        if done:
            return done
        if time.monotonic() - started > _PERMISSION_WAIT:
            raise errors.ValidationError(f"Google still does not know the account just made, {email}: try again in a few minutes")
        time.sleep(5)


def _wait_for_permission(key, bucket, prefix):
    """Once the new key reads the bucket: a permission reaches it within minutes,
    and a job started before that would read as a broken bucket."""
    from google.cloud import storage

    client = storage.Client.from_service_account_info(json.loads(key))
    started = time.monotonic()
    while True:
        try:
            list(client.list_blobs(bucket, prefix=prefix, max_results=1))
            return
        except Exception as exc:  # noqa: BLE001 - google's errors: said in one line
            if time.monotonic() - started > _PERMISSION_WAIT:
                raise errors.ValidationError(f"the key made for gs://{bucket} still cannot read it: {_said(exc)}") from None
            time.sleep(5)


def job_key(store):
    """The key of an account that reaches only store's prefix, for machines with
    no role (Vast, RunPod). Made once with your Google login and kept here 0600;
    only sealed to a machine does it leave this computer, and
    forget_job_key(store) ends it. A token that narrow lasts an hour at most,
    less than a training run, so it is a key."""
    bucket, prefix = parse(store)
    account, path = _job_account(store)
    if path.exists():
        return _job_key_in(path, store)
    client = _gcs()
    project = client.project
    email = f"{account}@{project}.iam.gserviceaccount.com"
    _iam("POST", f"projects/{project}/serviceAccounts",
         {"accountId": account, "serviceAccount": {"displayName": f"Zenthros jobs on {store}"}})
    _limit_to_prefix(client, bucket, prefix, email)
    made = _once_it_exists(lambda: _iam("POST", f"projects/{project}/serviceAccounts/{email}/keys", {}), email)
    key = base64.b64decode(made["privateKeyData"]).decode()
    _wait_for_permission(key, bucket, prefix)
    from zenthros import config

    config.write_private(path, key)
    return key


def _job_key_in(path, store):
    """The key job_key kept in path: a service account's, whole. Another is
    never sealed to a machine as its key."""
    text = path.read_text()
    try:
        key = json.loads(text)
    except ValueError:
        key = None
    if not isinstance(key, dict) or not key.get("private_key") or not key.get("client_email"):
        raise errors.ValidationError(f"{path} is not a whole key of the account for {store}: "
                                     f"zenthros.userstore.forget_job_key({store!r}) ends that account, and the next "
                                     "call makes another")
    return text


def forget_job_key(store):
    """Ends what job_key made for store: the account, its keys and its permission.
    Whatever a machine holds stops working."""
    bucket, _ = parse(store)
    account, path = _job_account(store)
    client = _gcs()
    email = f"{account}@{client.project}.iam.gserviceaccount.com"
    found = client.bucket(bucket)
    policy = found.get_iam_policy(requested_policy_version=3)
    policy.version = 3
    kept = [item for item in policy.bindings if f"serviceAccount:{email}" not in item.get("members", ())]
    if len(kept) != len(policy.bindings):
        policy.bindings[:] = kept
        found.set_iam_policy(policy)
    _iam("DELETE", f"projects/{client.project}/serviceAccounts/{email}")
    path.unlink(missing_ok=True)
