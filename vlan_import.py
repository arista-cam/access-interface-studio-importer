#!/usr/bin/env python3
"""
================================================================================
ARISTA CLOUDVISION VLAN IMPORTER
================================================================================

DESCRIPTION:
    Standalone script to bulk-import VLANs into CloudVision's AVD Campus
    Topology studio.  Reads a CSV of VLAN IDs and Names, then writes them
    to every Access-Pod under a chosen Campus-Pod (building pod).

    This replaces the partial VLAN-creation logic that was previously
    embedded in the interface import script.

USAGE:
    1. Place your VLAN CSV in the 'CSV' folder (or enter a path when prompted).
    2. Update 'CV_ADDR' and 'CV_TOKEN' below.
    3. Run:  python vlan_import.py
    4. Select the VLAN CSV, pick the target Campus-Pod(s), confirm.
    5. Review the workspace in CloudVision, submit, and push via Change Control.
    6. Then run the interface import script separately.

VLAN CSV STRUCTURE:
    The CSV needs at least two columns — one for VLAN ID and one for Name.
    Column names are detected automatically (looks for 'vlan'/'id' and 'name').

    Example:
        VLAN ID, VLAN Name
        10,      Data
        20,      Voice
        100,     Guest-WiFi

================================================================================
"""

import sys, csv, grpc, json, uuid, ssl, os, re
from collections import defaultdict
from google.protobuf.json_format import Parse

try:
    from google.protobuf import wrappers_pb2 as wrappers
    from arista.workspace.v1 import services as workspace_services
    from arista.workspace.v1 import workspace_pb2
    from arista.studio.v1 import services as studio_services
    from arista.studio.v1 import studio_pb2
    from arista.studio.v1.studio_pb2 import fmp_dot_wrappers__pb2
    from arista.tag.v2 import services as tag_services
except ImportError as e:
    print(f"\n[!] Missing Dependency: {e.name}")
    print("    Install with: pip install cloudvision grpcio --break-system-packages")
    sys.exit(1)

# =============================================================================
# Configuration — update these for your environment
# =============================================================================
CV_TOKEN = "API TOKEN"
CV_ADDR = "CVP IP ADDRESS"

TOPOLOGY_STUDIO_ID = "studio-avd-campus-fabric"
INTERFACE_STUDIO_ID = "studio-campus-access-interfaces"


# =============================================================================
# Helpers
# =============================================================================

def print_header(text):
    print(f"\n{'='*80}\n  {text}\n{'='*80}")

def print_step(text):
    print(f"  [i] {text}...", end=" ", flush=True)

def print_done(text="Done"):
    print(f"{text}")

def clean_int_str(s):
    return s.replace('.0', '') if s else s

def format_tag_query(label, value):
    if ' ' in value:
        return f'{label}:"{value}"'
    return f'{label}:{value}'

def parse_tag_query_value(query, label):
    prefix = f'{label}:'
    if not query.startswith(prefix):
        return None
    raw = query[len(prefix):]
    if raw.startswith('"') and raw.endswith('"'):
        return raw[1:-1]
    return raw


# =============================================================================
# CloudVision connectivity
# =============================================================================

def get_grpc_channel():
    cert = ssl.get_server_certificate((CV_ADDR, 443))
    creds = grpc.ssl_channel_credentials(root_certificates=cert.encode())
    return grpc.secure_channel(f"{CV_ADDR}:443", grpc.composite_channel_credentials(
        creds, grpc.access_token_call_credentials(CV_TOKEN)))


# =============================================================================
# CSV handling
# =============================================================================

def select_csv_file(prompt_label="Select CSV file"):
    csv_dir = "./CSV"

    while True:
        csv_path = None

        if os.path.exists(csv_dir):
            csv_files = [f for f in os.listdir(csv_dir) if f.endswith('.csv')]
            if csv_files:
                print(f"\nAvailable CSV files in {csv_dir}:")
                for i, f in enumerate(csv_files, 1):
                    print(f"  [{i}] {f}")

                choice = input(f"\n{prompt_label} [1-{len(csv_files)}]: ").strip()
                try:
                    csv_idx = int(choice) - 1
                    if 0 <= csv_idx < len(csv_files):
                        csv_path = os.path.join(csv_dir, csv_files[csv_idx])
                    else:
                        print("Invalid choice")
                        return None
                except ValueError:
                    print("Invalid input")
                    return None
            else:
                print(f"\nNo CSV files found in {csv_dir}")
                csv_path = input("Enter CSV file path: ").strip()
        else:
            print(f"\nCSV directory not found: {csv_dir}")
            csv_path = input("Enter CSV file path: ").strip()

        if not os.path.exists(csv_path):
            print(f"File not found: {csv_path}")
            return None

        print(f"\nUsing CSV: {csv_path}")
        return csv_path


def read_vlan_csv(filepath):
    """Read VLAN CSV and return {vlan_id (int): name (str)}."""
    with open(filepath) as f:
        reader = csv.DictReader(f)
        headers = reader.fieldnames or []

        id_col = None
        name_col = None
        for h in headers:
            hl = h.lower()
            if id_col is None and ('vlan' in hl or 'id' in hl):
                id_col = h
            if name_col is None and 'name' in hl:
                name_col = h

        if not id_col or not name_col:
            print(f"  [!] Could not detect VLAN ID and Name columns")
            print(f"      Found columns: {', '.join(headers)}")
            return None

        print(f"  Using columns: ID='{id_col}', Name='{name_col}'")

        vlan_map = {}
        for row in reader:
            raw_id_str = str(row.get(id_col, '')).lower()
            raw_id_str = raw_id_str.replace('vlan', '').strip()
            raw_id = clean_int_str(raw_id_str)
            name = str(row.get(name_col, '')).strip()

            if raw_id and raw_id.isdigit() and name:
                vlan_map[int(raw_id)] = name

        return vlan_map


# =============================================================================
# Topology studio — read structure & existing VLANs
# =============================================================================

def get_topology_data(channel):
    """Read the full topology studio committed state."""
    stub = studio_services.InputsServiceStub(channel)
    req = studio_services.InputsStreamRequest(
        partial_eq_filter=[studio_pb2.Inputs(
            key=studio_pb2.InputsKey(
                studio_id=wrappers.StringValue(value=TOPOLOGY_STUDIO_ID),
                workspace_id=wrappers.StringValue(value=""),
                path=fmp_dot_wrappers__pb2.RepeatedString(values=[])
            )
        )]
    )
    for resp in stub.GetAll(req):
        if not resp.value.key.path.values:
            return json.loads(resp.value.inputs.value)
    return {}


def get_topology_pod_structure(topology_data):
    """Parse campus pod info from topology data.
    Returns dict: campus_pod_name -> {campus_idx, campus_name, cpod_idx,
                                       svi_count, existing_vlan_ids}"""
    pod_structure = {}
    campus_services = topology_data.get("campusServices", [])

    for c_idx, service_entry in enumerate(campus_services):
        campus_query = service_entry.get("tags", {}).get("query", "")
        campus_name = parse_tag_query_value(campus_query, "Campus")

        service_group = service_entry.get("inputs", {}).get("campusServicesGroup", {})
        campus_pods_services = service_group.get("campusPodsServices", [])

        for cp_idx, cpod_service in enumerate(campus_pods_services):
            cpod_query = cpod_service.get("tags", {}).get("query", "")
            cpod_name = parse_tag_query_value(cpod_query, "Campus-Pod")

            if not cpod_name:
                continue

            services = cpod_service.get("inputs", {}).get("services", {})
            svis = services.get("svis", [])

            existing_ids = set()
            for svi in svis:
                vlan_id = svi.get("id")
                if vlan_id:
                    existing_ids.add(int(vlan_id))

            pod_structure[cpod_name] = {
                "campus_idx": c_idx,
                "campus_name": campus_name,
                "cpod_idx": cp_idx,
                "svi_count": len(svis),
                "existing_vlan_ids": existing_ids
            }

    return pod_structure


# =============================================================================
# Access-Pod discovery — find all Access-Pods per Campus-Pod
# =============================================================================

def get_access_pods_per_campus_pod(channel):
    """Query device tags to build a map of Campus-Pod -> set of Access-Pod names.
    Only reads COMMITTED tags (workspace_id="")."""
    stub = tag_services.TagAssignmentServiceStub(channel)

    device_pods = {}

    for resp in stub.GetAll(tag_services.TagAssignmentStreamRequest()):
        if resp.value.key.workspace_id.value != "":
            continue

        device_id = resp.value.key.device_id.value
        label = resp.value.key.label.value
        value = resp.value.key.value.value

        if device_id not in device_pods:
            device_pods[device_id] = {}
        device_pods[device_id][label] = value

    campus_pod_to_access_pods = defaultdict(set)
    for device_id, tags in device_pods.items():
        campus_pod = tags.get("Campus-Pod")
        access_pod = tags.get("Access-Pod")
        if campus_pod and access_pod:
            campus_pod_to_access_pods[campus_pod].add(access_pod)

    return dict(campus_pod_to_access_pods)


def get_access_pods_from_interface_studio(channel):
    """Fallback: read the interface studio to find Access-Pods per Campus-Pod."""
    stub = studio_services.InputsServiceStub(channel)
    req = studio_services.InputsStreamRequest(
        partial_eq_filter=[studio_pb2.Inputs(
            key=studio_pb2.InputsKey(
                studio_id=wrappers.StringValue(value=INTERFACE_STUDIO_ID),
                workspace_id=wrappers.StringValue(value=""),
                path=fmp_dot_wrappers__pb2.RepeatedString(values=[])
            )
        )]
    )

    campus_pod_to_access_pods = defaultdict(set)

    for resp in stub.GetAll(req):
        if not resp.value.key.path.values:
            data = json.loads(resp.value.inputs.value)
            for campus in data.get("campus", []):
                for cpod in campus.get("inputs", {}).get("campusPod", []):
                    cpod_query = cpod.get("tags", {}).get("query", "")
                    cpod_name = parse_tag_query_value(cpod_query, "Campus-Pod")
                    if not cpod_name:
                        continue
                    for apod in cpod.get("inputs", {}).get("accessPod", []):
                        apod_query = apod.get("tags", {}).get("query", "")
                        apod_name = parse_tag_query_value(apod_query, "Access-Pod")
                        if apod_name:
                            campus_pod_to_access_pods[cpod_name].add(apod_name)

    return dict(campus_pod_to_access_pods)


# =============================================================================
# VLAN writing
# =============================================================================

def _write_svi_field(config_stub, ws_id, c_idx, cp_idx, svi_idx, field_name, value):
    """Write a single SVI field to the topology studio."""
    path_values = [
        "campusServices", str(c_idx), "inputs",
        "campusServicesGroup", "campusPodsServices", str(cp_idx),
        "inputs", "services", "svis", str(svi_idx), field_name
    ]

    json_request = json.dumps({
        "values": [{
            "remove": False,
            "inputs": json.dumps(value),
            "key": {
                "studioId": TOPOLOGY_STUDIO_ID,
                "workspaceId": ws_id,
                "path": {"values": path_values}
            }
        }]
    })

    req = Parse(json_request, studio_services.InputsConfigSetSomeRequest(), False)
    for _ in config_stub.SetSome(req, timeout=30):
        pass


def create_vlans_for_campus_pod(channel, ws_id, vlans_to_create, pod_info, access_pod_names):
    """Write VLANs to a single Campus-Pod in the topology studio.
    Each VLAN gets ALL access pods in the building pod assigned to it.

    vlans_to_create: {vlan_id: name}  — only VLANs not already present
    pod_info: dict from get_topology_pod_structure for this Campus-Pod
    access_pod_names: set of Access-Pod names to assign to each VLAN
    """
    config_stub = studio_services.InputsConfigServiceStub(channel)

    c_idx = pod_info["campus_idx"]
    cp_idx = pod_info["cpod_idx"]
    svi_offset = pod_info["svi_count"]

    devices_array = []
    for ap_name in sorted(access_pod_names):
        devices_array.append({
            "tagQuery": {"tags": {"query": format_tag_query("Access-Pod", ap_name)}},
            "ipVirtualRouterSubnet": None,
            "enabled": None
        })

    total = 0
    for i, (vlan_id, vlan_name) in enumerate(sorted(vlans_to_create.items())):
        svi_idx = svi_offset + i

        _write_svi_field(config_stub, ws_id, c_idx, cp_idx, svi_idx, "id", vlan_id)
        _write_svi_field(config_stub, ws_id, c_idx, cp_idx, svi_idx, "name", vlan_name)
        _write_svi_field(config_stub, ws_id, c_idx, cp_idx, svi_idx, "enabled", "Yes")

        if devices_array:
            _write_svi_field(config_stub, ws_id, c_idx, cp_idx, svi_idx, "devices", devices_array)

        total += 1
        print(f"      VLAN {vlan_id:>4} → {vlan_name}")

    return total


# =============================================================================
# Workspace
# =============================================================================

def create_workspace(channel, label="VLAN_Import"):
    ws_id = str(uuid.uuid4())
    stub = workspace_services.WorkspaceConfigServiceStub(channel)
    stub.Set(workspace_services.WorkspaceConfigSetRequest(value=workspace_pb2.WorkspaceConfig(
        key=workspace_pb2.WorkspaceKey(workspace_id=wrappers.StringValue(value=ws_id)),
        display_name=wrappers.StringValue(value=f"{label}_{ws_id[:8]}")
    )))
    return ws_id


def build_workspace(channel, ws_id):
    ws_stub = workspace_services.WorkspaceConfigServiceStub(channel)
    ws_stub.Set(workspace_services.WorkspaceConfigSetRequest(value=workspace_pb2.WorkspaceConfig(
        key=workspace_pb2.WorkspaceKey(workspace_id=wrappers.StringValue(value=ws_id)),
        request=1,
        request_params=workspace_pb2.RequestParams(
            request_id=wrappers.StringValue(value=str(uuid.uuid4())))
    )))


# =============================================================================
# Main
# =============================================================================

def main():
    print_header("ARISTA CLOUDVISION VLAN IMPORTER")

    # --- Step 1: Select and read VLAN CSV ---
    csv_file = select_csv_file("Select VLAN CSV file")
    if not csv_file:
        return

    print_step("Reading VLAN CSV")
    vlan_map = read_vlan_csv(csv_file)
    if vlan_map is None:
        return
    print_done(f"({len(vlan_map)} VLANs)")

    print(f"\n  VLANs from CSV:")
    for vid in sorted(vlan_map):
        print(f"    VLAN {vid:>4} → {vlan_map[vid]}")

    # --- Step 2: Connect & read topology ---
    print_header("PHASE 1: CONNECT TO CLOUDVISION")
    grpc_channel = get_grpc_channel()

    print_step("Reading topology studio")
    topology_data = get_topology_data(grpc_channel)
    topology_pods = get_topology_pod_structure(topology_data)
    print_done(f"({len(topology_pods)} Campus-Pods found)")

    if not topology_pods:
        print("\n  [!] ERROR: No Campus-Pods found in topology studio")
        return

    # --- Step 3: Discover Access-Pods per Campus-Pod ---
    print_step("Discovering Access-Pods from device tags")
    cpod_to_apods = get_access_pods_per_campus_pod(grpc_channel)
    print_done(f"({sum(len(v) for v in cpod_to_apods.values())} Access-Pods across {len(cpod_to_apods)} Campus-Pods)")

    # Fallback: also check the interface studio for Access-Pods
    studio_cpod_to_apods = get_access_pods_from_interface_studio(grpc_channel)
    for cpod, apods in studio_cpod_to_apods.items():
        if cpod in cpod_to_apods:
            cpod_to_apods[cpod] |= apods
        else:
            cpod_to_apods[cpod] = apods

    # --- Step 4: Select target Campus-Pod(s) ---
    print_header("PHASE 2: SELECT TARGET CAMPUS-POD(S)")

    available_cpods = sorted(topology_pods.keys())
    print(f"\n  Available Campus-Pods in topology studio:\n")
    for i, cpod_name in enumerate(available_cpods, 1):
        info = topology_pods[cpod_name]
        existing = len(info["existing_vlan_ids"])
        ap_count = len(cpod_to_apods.get(cpod_name, set()))
        campus = info.get("campus_name", "?")
        print(f"    [{i}] {cpod_name}  (Campus: {campus}, Existing VLANs: {existing}, Access-Pods: {ap_count})")

    print(f"\n    [A] All Campus-Pods")

    choice = input(f"\n  Select Campus-Pod(s) [1-{len(available_cpods)}, comma-separated, or A for all]: ").strip()

    if choice.lower() == 'a':
        selected_cpods = available_cpods
    else:
        selected_cpods = []
        for part in choice.split(','):
            part = part.strip()
            try:
                idx = int(part) - 1
                if 0 <= idx < len(available_cpods):
                    selected_cpods.append(available_cpods[idx])
                else:
                    print(f"  Invalid choice: {part}")
                    return
            except ValueError:
                print(f"  Invalid input: {part}")
                return

    if not selected_cpods:
        print("  No Campus-Pods selected")
        return

    # --- Step 5: Calculate what needs to be created ---
    print_header("PHASE 3: VLAN ANALYSIS")

    grand_total_new = 0

    for cpod_name in selected_cpods:
        info = topology_pods[cpod_name]
        existing_ids = info["existing_vlan_ids"]
        access_pods = cpod_to_apods.get(cpod_name, set())

        new_vlans = {v: n for v, n in vlan_map.items() if v not in existing_ids}
        already_exist = set(vlan_map.keys()) & existing_ids

        print(f"\n  [{cpod_name}]")
        print(f"    Campus: {info.get('campus_name', '?')}")
        print(f"    Existing VLANs in topology: {len(existing_ids)}")
        print(f"    VLANs already present (will skip): {len(already_exist)}")
        print(f"    New VLANs to create: {len(new_vlans)}")
        print(f"    Access-Pods to assign: {len(access_pods)}")

        if access_pods:
            for ap in sorted(access_pods):
                print(f"      - {ap}")
        else:
            print(f"    [!] WARNING: No Access-Pods found for this Campus-Pod")

        if new_vlans:
            print(f"    New VLANs:")
            for vid in sorted(new_vlans):
                print(f"      VLAN {vid:>4} → {new_vlans[vid]}")

        grand_total_new += len(new_vlans)

    if grand_total_new == 0:
        print(f"\n  All VLANs from the CSV already exist in the selected Campus-Pod(s).")
        print(f"  Nothing to do.")
        return

    confirm = input(f"\n  Proceed with creating {grand_total_new} VLAN(s)? (y/n): ").strip().lower()
    if confirm != 'y':
        print("  Aborted")
        return

    # --- Step 6: Create workspace and write VLANs ---
    print_header("PHASE 4: VLAN CREATION")

    print_step("Creating workspace")
    ws_id = create_workspace(grpc_channel)
    print_done(f"({ws_id[:8]})")

    total_written = 0

    for cpod_name in selected_cpods:
        info = topology_pods[cpod_name]
        existing_ids = info["existing_vlan_ids"]
        access_pods = cpod_to_apods.get(cpod_name, set())

        new_vlans = {v: n for v, n in vlan_map.items() if v not in existing_ids}

        if not new_vlans:
            print(f"\n    {cpod_name}: all VLANs already exist — skipping")
            continue

        print(f"\n    {cpod_name}: writing {len(new_vlans)} VLANs...")
        count = create_vlans_for_campus_pod(grpc_channel, ws_id, new_vlans, info, access_pods)
        total_written += count
        print(f"    {cpod_name}: done ({count} VLANs)")

    # --- Step 7: Build workspace ---
    print_step("Triggering workspace build")
    build_workspace(grpc_channel, ws_id)
    print_done()

    # --- Done ---
    print_header("VLAN IMPORT COMPLETE")
    print(f"  Workspace: https://{CV_ADDR}/cv/provisioning/workspaces?ws={ws_id}")
    print(f"  VLANs written: {total_written}")
    print(f"\n  Next steps:")
    print(f"    1. Open the workspace URL above")
    print(f"    2. Review the VLAN changes in the topology studio")
    print(f"    3. Submit the workspace and execute the Change Control")
    print(f"    4. Run the interface import script separately")


if __name__ == "__main__":
    main()
