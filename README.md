# Arista CloudVision Bulk Importer

Two standalone scripts for bulk-provisioning in Arista CloudVision Studios:

1. **`vlan_import.py`** — Imports VLANs from CSV into the AVD Campus Topology studio
2. **`access_int_vlan_check.py`** — Imports access interfaces from CSV into the Campus Access Interfaces studio

Run the VLAN import first, then the interface import.

---

## 🛠️ Prerequisites

* **Python 3.8+**
* **CloudVision Service Account Token** (with API write access).
* **Arista CV APIs** installed on your local machine.

### Installation

Clone the repo and install the dependencies:

```bash
pip install -r requirements.txt
```

---

## 1. VLAN Import (`vlan_import.py`)

Reads a CSV of VLAN IDs and Names, then writes them to the AVD Campus Topology studio. Each VLAN is assigned to **all Access-Pods** under the selected Campus-Pod(s).

### VLAN CSV Structure

| VLAN ID | VLAN Name  |
| :------ | :--------- |
| 10      | Data       |
| 20      | Voice      |
| 100     | Guest-WiFi |

Column names are detected automatically (looks for columns containing "vlan"/"id" and "name").

### Usage

1. Place your VLAN CSV into the `/CSV` directory.
2. Update `CV_ADDR` and `CV_TOKEN` in the script.
3. Run: `python vlan_import.py`
4. Select the VLAN CSV file, choose target Campus-Pod(s), confirm.
5. Review and submit the workspace in CloudVision.

---

## 2. Interface Import (`access_int_vlan_check.py`)

Reads a CSV of port mappings and writes access interface configuration to the Campus Access Interfaces studio.

### Interface CSV Structure

| New_Switch | Port | Mode | Port Profile | Access | Voice | Description |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| Leaf-01 | 1 | Access | A10 | 10 | | User Port |
| Leaf-01 | 2 | Access | A10-V20 | 10 | 20 | Phone + PC |
| Leaf-02 | 48 | Trunk | UPLINK | 1 | | Core Link |

### Usage

1. **Run `vlan_import.py` first** to ensure all required VLANs exist.
2. Place your interface mapping CSV into the `/CSV` directory.
3. Update `CV_ADDR` and `CV_TOKEN` in the script.
4. Run: `python access_int_vlan_check.py`
5. Select the interface CSV file from the interactive menu.
6. Follow the link provided at the end to view your generated **CloudVision Workspace**.

---

### ⚠️ Troubleshooting: cEOS & Labs

Arista Studios often perform capability checks on device models. Because `cEOS` (containerized EOS) does not technically support hardware features like "Phone VLANs" or "PoE," the Studio may refuse to generate configuration commands.

**The Fix:**
Inside your CloudVision Studio, go to **Advanced Settings > Custom Platform Settings** and add the following YAML to force feature support for your lab:

```yaml
custom_platform_settings:
  - platforms:
      - cEOS.*
    feature_support:
      phone: true
      poe: true
