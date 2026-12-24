# DataExport
Subcommand for the command line client for Deckhouse.

The export target is referenced by **kind** (`targetRef.kind`, the API group is
derived from it). Supported target kinds and their CLI aliases:

| Kind | Aliases |
| --- | --- |
| `PersistentVolumeClaim` | `pvc`, `persistentvolumeclaim` |
| `VolumeSnapshot` | `vs`, `volumesnapshot` |
| `VirtualDisk` | `vd`, `virtualdisk` |
| `VirtualDiskSnapshot` | `vds`, `virtualdisksnapshot` |

### Which module serves DataExport

Two Deckhouse modules serve the same CRD under different API groups:

| Module | API group |
| --- | --- |
| `storage-foundation` | `storage-foundation.deckhouse.io/v1alpha1` |
| `storage-volume-data-manager` | `storage.deckhouse.io/v1alpha1` |

`d8 data` picks one per invocation instead of being built against a fixed group, because editions
differ in which module they ship: `storage-foundation` supersedes the other, but an edition without
it carries `storage-volume-data-manager` alone.

The choice is made from two questions the API server is asked before the command does any work:
which of the two groups it serves (discovery), and which of them the calling user may read in the
target namespace (`SelfSubjectAccessReview`). `storage-foundation` wins when both answers are yes
for it; otherwise the other module is used. Both questions are answerable by any authenticated
user, so this works for the ordinary users who run `d8 data` and not only for cluster admins.

The two answers are kept apart on purpose, so the error you get names the one thing that has to
change: a group that nothing serves means the module is not enabled, while a served group you are
not authorized for means an RBAC grant is missing. Check the latter with:

```shell
d8 k auth can-i get dataexports.storage-foundation.deckhouse.io -n NAMESPACE
d8 k auth can-i get dataexports.storage.deckhouse.io -n NAMESPACE
```

### Available Commands:
* create      - Create k8s DataExport object.
* download    - Download the exported data.

### Examples
#### create
```shell
d8 data create export-name pvc/test-pvc-name
```

#### download

```shell
d8 data export download -n project pvc/my-volume mydir/file.txt -o file.txt
d8 data export download -n project pvc/my-volume mydir/ -o out_dir
d8 data export download -n project vd/my-disk -o disk.img
```

What `-o` means depends on what is downloaded:

| Source | `-o` |
| --- | --- |
| A file inside the volume | File name |
| A Block volume | File name |
| A Filesystem volume without a path, its root holds a single file | File name |
| A directory (the path ends with `/`, including `/` itself) | Directory, created if it does not exist |
| A Filesystem volume without a path, anything else in its root | Directory, created if it does not exist |

If `-o` is an existing directory, a single file is saved inside it under its own name, and a Block volume under the
name of the DataExport. For a volume without a path, a trailing `/` in `-o` always means a directory. An empty
`lost+found` in the root of the volume is not counted.

Without `-o`, the data is saved to the current directory. If the download fails, the command exits with a non-zero code.

`download` and `list` create a DataExport when they are given a volume, for example `vd/my-disk`. While this DataExport
exists, the volume cannot be used. With `--cleanup` the command deletes it at the end, also after a failure. If the
deletion does not succeed, the command exits with a non-zero code and prints how to delete the DataExport. A DataExport
passed by its own name is not deleted by `--cleanup`.

With `--cleanup`, Ctrl+C or SIGTERM stops the command and deletes the DataExport, which takes up to 25 seconds, or longer if an expired DataExport is being created again at that moment. A second
signal ends the command at once, and the DataExport may stay in the cluster.

#### create from a snapshot

1. Enable snapshot-controller module

```shell
kubectl apply -f -<<EOF
apiVersion: deckhouse.io/v1alpha1
kind: ModuleConfig
metadata:
  name: snapshot-controller
spec:
  enabled: true
  version: 1
EOF
```

2. Get a volume snapshot class name - this entity is created automatically for each type of CSI and is needed for creating a snapshot.
For example, "sds-local-volume-snapshot-class" as shown in the example below

```shell
kubectl get volumesnapshotclass

sds-local-volume-snapshot-class   local.csi.storage.deckhouse.io   Delete           22h
```

3. Create a snapshot of a needed volume 

```shell
kubectl apply -f -<<EOF
apiVersion: snapshot.storage.k8s.io/v1
kind: VolumeSnapshot
metadata:
  name: my-snapshot
  namespace: <name of the namespace where the PVC is located>
spec:
  volumeSnapshotClassName: <volume snapshot class name>
  source:
    persistentVolumeClaimName: <name of the PVC to snapshot>
EOF
```

4. Check that snapshot is created normally and ready to use (usually takes a few minutes to be ready):
```shell
kubectl -n <name of the namespace> get volumesnapshot my-snapshot

NAMESPACE       NAME                  READYTOUSE   SOURCEPVC                        SOURCESNAPSHOTCONTENT   RESTORESIZE   SNAPSHOTCLASS                     SNAPSHOTCONTENT                                  
<namespace>    my-snapshot          true         test-pvc-for-snapshot                           2Gi           sds-local-volume-snapshot-class   snapcontent-faf2ab1f-891d-4e5e-972c-334a490c99d8
```

5. Create data export from that snapshot using d8 command as shown in the example below 
```shell
d8 data create export-name vs/my-snapshot
```
