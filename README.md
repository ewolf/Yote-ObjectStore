# Yote-ObjectStore

Store and lazily load Perl objects, hashes and arrays as one tree that grows from a root object. Data is kept in a
[Yote-RecordStore](https://github.com/ewolf/Yote-RecordStore) (fixed-record binary files), so there is no database
and no schema.

## Synopsis

```perl
use Yote::ObjectStore;

my $store = Yote::ObjectStore->open_object_store( "/path/to/data" );  # a directory or a RecordStore

$store->lock;

my $root = $store->fetch_root;

my $count = $root->get_count( 0 );          # get with a default
$root->set_count( $count + 1 );

my $list  = $root->get_list( [] );          # arrays and hashes are stored too
push @$list, "another";

my $thing = $store->new_obj( { name => "widget" } );
$root->set_thing( $thing );
$thing->get_name;                           # "widget"

my $same = $store->fetch_path( "/thing" );  # walk from the root by field name

$store->save;                               # writes every changed object
$store->unlock;
```

## How it works

- **Root:** every store has one root object. Everything else is reached from it.
- **Fields:** fields don't need to be declared. `set_anything($value)` creates the field, and
  `get_anything($default)` sets the default the first time.
- **Lazy loading:** objects, arrays and hashes are loaded from disk when you first touch them. Each one is kept in
  memory only once.
- **Saving:** changes are tracked, and `save` writes every changed object. `save($obj)` saves just one.
- **Paths:** `fetch_path("/a/b/c")` follows fields (or hash keys) from the root.
- **History:** pass `logdir => $dir` to `open_object_store` to log every save to that directory.

## Requirements

- Perl 5.16 or later
- [Yote-RecordStore](https://github.com/ewolf/Yote-RecordStore)

## Related

- [Yote-SQLObjectStore](https://github.com/ewolf/Yote-SQLObjectStore): the same idea on top of SQLite or MariaDB.
- [rust_object_store](https://github.com/ewolf/rust_object_store): a Rust port.

## License

Artistic License 2.0. See [LICENSE](LICENSE).
