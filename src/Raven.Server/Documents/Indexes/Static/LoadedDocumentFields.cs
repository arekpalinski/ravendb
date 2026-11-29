using System;
using System.Collections.Generic;
using System.IO;
using System.Runtime.InteropServices;
using System.Text;
using Raven.Client;
using Raven.Server.ServerWide;
using Sparrow;
using Sparrow.Binary;
using Sparrow.Json;
using Voron;

namespace Raven.Server.Documents.Indexes.Static
{
    // top-level fields that the maps of an index read from the documents returned by LoadDocument
    public sealed class LoadedDocumentFields
    {
        private const byte FormatVersion = 1;

        // a field can be added but never removed or reordered, a persisted state hashes the first N fields
        private readonly List<(string Name, byte[] Utf8Name)> _names = new();
        private readonly HashSet<string> _knownNames = new(StringComparer.Ordinal);
        private readonly Dictionary<string, Collection> _collections = new(StringComparer.OrdinalIgnoreCase);

        public int Count => _names.Count;

        // bumped on every change so the storage knows when to persist
        public int Version { get; private set; }

        public int PersistedVersion;

        // for the documents loaded by a collection name that changes aren't handled for (e.g. NoTracking.LoadDocument),
        // a whole document read there can't be covered by reindexing on every change of that collection, so it stops the comparison in the entire index
        private const string NotHandledCollection = "";

        public Collection For(string collection)
        {
            ref var result = ref CollectionsMarshal.GetValueRefOrAddDefault(_collections, collection, out _);
            return result ??= new Collection(this);
        }

        public Collection ForNotHandledCollection()
        {
            return For(NotHandledCollection);
        }

        public bool IsWholeDocumentRead(string collection)
        {
            if (_collections.TryGetValue(NotHandledCollection, out var result) && result.WholeDocumentRead)
                return true;

            return _collections.TryGetValue(collection, out result) && result.WholeDocumentRead;
        }

        internal (string Name, byte[] Utf8Name) GetName(int position) => _names[position];

        private void Add(string name)
        {
            if (_knownNames.Add(name) == false)
                return;

            _names.Add((name, Encoding.UTF8.GetBytes(name)));
            Version++;
        }

        public byte[] Serialize()
        {
            using (var stream = new MemoryStream())
            using (var writer = new BinaryWriter(stream, Encoding.UTF8))
            {
                writer.Write(FormatVersion);

                writer.Write(_names.Count);
                foreach (var (name, _) in _names)
                    writer.Write(name);

                var wholeDocumentCollections = new List<string>();
                foreach (var (name, collection) in _collections)
                {
                    if (collection.WholeDocumentRead)
                        wholeDocumentCollections.Add(name);
                }

                writer.Write(wholeDocumentCollections.Count);
                foreach (var name in wholeDocumentCollections)
                    writer.Write(name);

                writer.Flush();
                return stream.ToArray();
            }
        }

        public static LoadedDocumentFields Deserialize(Stream stream)
        {
            var fields = new LoadedDocumentFields();
            if (stream == null)
                return fields;

            using (var reader = new BinaryReader(stream, Encoding.UTF8))
            {
                var format = reader.ReadByte();
                if (format != FormatVersion)
                    throw new InvalidDataException($"Unknown format of loaded document fields: {format}");

                var count = reader.ReadInt32();
                for (var i = 0; i < count; i++)
                    fields.Add(reader.ReadString());

                count = reader.ReadInt32();
                for (var i = 0; i < count; i++)
                    fields.For(reader.ReadString()).WholeDocumentRead = true;
            }

            fields.PersistedVersion = fields.Version;
            return fields;
        }

        public sealed class Collection
        {
            private readonly LoadedDocumentFields _fields;

            // set when a map reads the document in a way that isn't a read of a top-level field,
            // a change of a document loaded from such collection always reindexes the documents referencing it
            public bool WholeDocumentRead { get; internal set; }

            public Collection(LoadedDocumentFields fields)
            {
                _fields = fields;
            }

            public void FieldRead(string name)
            {
                _fields.Add(name);
            }

            public void MarkWholeDocumentRead()
            {
                if (WholeDocumentRead)
                    return;

                WholeDocumentRead = true;
                _fields.Version++;
            }
        }
    }

    public enum LoadedDocumentStateKind : byte
    {
        None = 0,

        // every document referencing it was indexed with the hashed values of the first FieldsCount fields
        Hash = 1,

        // every document referencing it was indexed when it didn't exist
        Missing = 2,

        // unknown, the documents referencing it need to be indexed again on its next change
        Dirty = 3
    }

    [StructLayout(LayoutKind.Sequential, Pack = 1)]
    public struct LoadedDocumentState
    {
        public ulong Hash;
        public int FieldsCount;
        public LoadedDocumentStateKind Kind;

        public static readonly LoadedDocumentState Dirty = new() { Kind = LoadedDocumentStateKind.Dirty };

        public static readonly LoadedDocumentState Missing = new() { Kind = LoadedDocumentStateKind.Missing };
    }

    // states of the loaded documents that were read or changed in the current indexing batch
    public sealed unsafe class LoadedDocumentStates : IDisposable
    {
        private readonly LoadedDocumentFields _fields;
        private readonly IndexStorage _indexStorage;
        private readonly UnmanagedBuffersPoolWithLowMemoryHandling _buffersPool;
        private readonly Dictionary<string, Dictionary<Slice, Entry>> _byCollection = new(StringComparer.OrdinalIgnoreCase);

        private AllocatedMemoryData _buffer;
        private int _bufferPos;

        public LoadedDocumentStates(LoadedDocumentFields fields, IndexStorage indexStorage, UnmanagedBuffersPoolWithLowMemoryHandling buffersPool)
        {
            _fields = fields;
            _indexStorage = indexStorage;
            _buffersPool = buffersPool;
        }

        public LoadedDocumentFields Fields => _fields;

        private sealed class Entry
        {
            public LoadedDocumentState State;
            public bool Modified;

            // the loaded document version and the number of fields that were already compared with the state
            public long CheckedEtag = -1;
            public int CheckedFieldsCount = -1;
        }

        private Entry GetEntry(string collection, Slice key, RavenTransaction tx)
        {
            ref var entries = ref CollectionsMarshal.GetValueRefOrAddDefault(_byCollection, collection, out _);
            entries ??= new Dictionary<Slice, Entry>(SliceComparer.Instance);

            if (entries.TryGetValue(key, out var entry))
                return entry;

            entry = new Entry { State = _indexStorage.ReadLoadedDocumentState(tx, collection, key) };

            // the key is kept until the states are written at the end of the batch, the caller can release its own one
            entries[key.Clone(tx.InnerTransaction.Allocator)] = entry;

            return entry;
        }

        public LoadedDocumentState Get(string collection, Slice key, RavenTransaction tx)
        {
            if (_byCollection.TryGetValue(collection, out var entries) && entries.TryGetValue(key, out var entry))
                return entry.State;

            // not kept here, most of the changed documents of a referenced collection have no state
            return _indexStorage.ReadLoadedDocumentState(tx, collection, key);
        }

        public void Set(string collection, Slice key, RavenTransaction tx, LoadedDocumentState state)
        {
            var entry = GetEntry(collection, key, tx);
            entry.State = state;
            entry.Modified = true;
            entry.CheckedEtag = -1;
            entry.CheckedFieldsCount = -1;
        }

        // called for every document loaded by a map, after the map of the item was completed
        public void OnLoaded(string collection, Slice key, Document document, RavenTransaction tx)
        {
            var entry = GetEntry(collection, key, tx);
            var etag = document?.Etag ?? 0;
            var fieldsCount = _fields.Count;

            if (entry.CheckedEtag == etag && entry.CheckedFieldsCount == fieldsCount)
                return;

            entry.CheckedEtag = etag;
            entry.CheckedFieldsCount = fieldsCount;

            switch (entry.State.Kind)
            {
                case LoadedDocumentStateKind.None:
                    Change(entry, document == null ? LoadedDocumentState.Missing : CalculateState(document, fieldsCount));
                    break;

                case LoadedDocumentStateKind.Missing:
                    if (document != null)
                        Change(entry, LoadedDocumentState.Dirty);
                    break;

                case LoadedDocumentStateKind.Hash:
                    // the state is never replaced by a hash of another version of the document here,
                    // other documents referencing it were indexed with the version the state describes
                    if (document == null || Matches(document, entry.State) == false)
                        Change(entry, LoadedDocumentState.Dirty);
                    else if (fieldsCount > entry.State.FieldsCount)
                        Change(entry, CalculateState(document, fieldsCount));
                    break;

                case LoadedDocumentStateKind.Dirty:
                    break;

                default:
                    throw new NotSupportedException($"Unknown state of a loaded document: {entry.State.Kind}");
            }
        }

        private static void Change(Entry entry, LoadedDocumentState state)
        {
            entry.State = state;
            entry.Modified = true;
        }

        public bool Matches(Document document, LoadedDocumentState state)
        {
            return state.Kind == LoadedDocumentStateKind.Hash &&
                   state.FieldsCount <= _fields.Count &&
                   TryCalculateHash(document, state.FieldsCount, out var hash) &&
                   hash == state.Hash;
        }

        public LoadedDocumentState CalculateState(Document document)
        {
            return CalculateState(document, _fields.Count);
        }

        private LoadedDocumentState CalculateState(Document document, int fieldsCount)
        {
            if (TryCalculateHash(document, fieldsCount, out var hash) == false)
                return LoadedDocumentState.Dirty;

            return new LoadedDocumentState { Kind = LoadedDocumentStateKind.Hash, Hash = hash, FieldsCount = fieldsCount };
        }

        public void Write(RavenTransaction tx)
        {
            foreach (var (collection, entries) in _byCollection)
            {
                foreach (var (key, entry) in entries)
                {
                    if (entry.Modified == false)
                        continue;

                    _indexStorage.WriteLoadedDocumentState(tx, collection, key, entry.State);
                    entry.Modified = false;
                }
            }

            _indexStorage.WriteLoadedDocumentFields(tx, _fields);
        }

        // same approach as in ReduceKeyProcessor - the values are written to a buffer that is hashed at the end,
        // but here two different documents must never produce the same buffer:
        // every value has its type, variable size values have their length, missing field differs from null one
        private bool TryCalculateHash(Document document, int fieldsCount, out ulong hash)
        {
            _bufferPos = 0;
            hash = 0;

            // document id is exposed to the map and its casing can change without any change in the document data
            Write(document.Id.Buffer, document.Id.Size);

            // LoadDocument returns the document only by the name of its collection,
            // and a resolved conflict can put it in another collection without deleting it first
            if (document.TryGetMetadata(out var metadata) && metadata.TryGet(Constants.Documents.Metadata.Collection, out LazyStringValue collection))
                Write(collection.Buffer, collection.Size);
            else
                WriteInt(-1);

            var data = document.Data;
            var prop = new BlittableJsonReaderObject.PropertyDetails();

            for (var i = 0; i < fieldsCount; i++)
            {
                var (name, utf8Name) = _fields.GetName(i);
                fixed (byte* namePtr = utf8Name)
                    Write(namePtr, utf8Name.Length);

                // same lookup as the one the map does when it reads the field
                var index = data.GetPropertyIndex(name);
                if (index == -1)
                {
                    WriteByte(0);
                    continue;
                }

                WriteByte(1);

                data.GetPropertyByIndex(index, ref prop);
                if (TryWriteValue(prop.Value, prop.Token) == false)
                    return false;
            }

            hash = Hashing.XXHash64.CalculateInline(_buffer.Address, (ulong)_bufferPos);
            return true;
        }

        private bool TryWriteValue(object value, BlittableJsonToken token)
        {
            WriteByte((byte)(token & BlittableJsonReaderBase.TypesMask));

            switch (value)
            {
                case null:
                    return true;

                case LazyStringValue lsv:
                    Write(lsv.Buffer, lsv.Size);
                    return true;

                case LazyCompressedStringValue lcsv:
                    WriteInt(lcsv.UncompressedSize);
                    Write(lcsv.Buffer, lcsv.CompressedSize);
                    return true;

                case long l:
                    CopyToBuffer((byte*)&l, sizeof(long));
                    return true;

                case bool b:
                    WriteByte(b ? (byte)1 : (byte)0);
                    return true;

                case LazyNumberValue lnv:
                    Write(lnv.Inner.Buffer, lnv.Inner.Size);
                    return true;

                case BlittableJsonReaderObject json:
                    return TryWriteObject(json);

                case BlittableJsonReaderArray array:
                    WriteInt(array.Length);
                    for (var i = 0; i < array.Length; i++)
                    {
                        var (item, itemToken) = array.GetValueTokenTupleByIndex(i);
                        if (TryWriteValue(item, itemToken) == false)
                            return false;
                    }

                    return true;

                default:
                    // unknown type of a value (e.g. raw blob), the state of such document is always dirty
                    return false;
            }
        }

        private bool TryWriteObject(BlittableJsonReaderObject json)
        {
            var prop = new BlittableJsonReaderObject.PropertyDetails();

            using (var buffers = json.GetPropertiesByInsertionOrder())
            {
                WriteInt(buffers.Size);

                for (var i = 0; i < buffers.Size; i++)
                {
                    json.GetPropertyByIndex(buffers.Properties[i], ref prop);

                    Write(prop.Name.Buffer, prop.Name.Size);

                    if (TryWriteValue(prop.Value, prop.Token) == false)
                        return false;
                }
            }

            return true;
        }

        private void Write(byte* value, int size)
        {
            WriteInt(size);
            CopyToBuffer(value, size);
        }

        private void WriteInt(int value)
        {
            CopyToBuffer((byte*)&value, sizeof(int));
        }

        private void WriteByte(byte value)
        {
            CopyToBuffer(&value, sizeof(byte));
        }

        private void CopyToBuffer(byte* value, int size)
        {
            if (_buffer == null || _bufferPos + size > _buffer.SizeInBytes)
            {
                var newBuffer = _buffersPool.Allocate(Bits.NextAllocationSize(_bufferPos + size));
                if (_buffer != null)
                {
                    Memory.Copy(newBuffer.Address, _buffer.Address, _bufferPos);
                    _buffersPool.Return(_buffer);
                }

                _buffer = newBuffer;
            }

            Memory.Copy(_buffer.Address + _bufferPos, value, size);
            _bufferPos += size;
        }

        public void Dispose()
        {
            if (_buffer == null)
                return;

            _buffersPool.Return(_buffer);
            _buffer = null;
        }
    }
}
