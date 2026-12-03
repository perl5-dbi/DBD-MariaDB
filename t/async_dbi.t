use strict;
use warnings;

use Test::More;
use DBI;
use Time::HiRes qw(sleep);

BEGIN {
    my $has_async_dbi = eval { DBI->import(':async'); 1 };
    if (!$has_async_dbi || !defined &DBI::is_wouldblock) {
        plan skip_all => 'DBI non-blocking core (:async) is not available';
    }
}

use vars qw($test_dsn $test_user $test_password);
require './t/lib.pl';

my $dbh = DbiTestConnect(
    $test_dsn,
    $test_user,
    $test_password,
    { RaiseError => 1, PrintError => 0, AutoCommit => 1 },
);

if (!$dbh->can('_async_read_ready') || !DBD::MariaDB::db->can('_async_read_ready')) {
    plan skip_all => 'DBD::MariaDB was not built with DBI non-blocking core support';
}
if ($dbh->{mariadb_serverversion} < 50012) {
    plan skip_all => 'Servers < 5.0.12 do not support SLEEP()';
}
if ($dbh->{mariadb_hostinfo} eq 'Embedded') {
    plan skip_all => 'Async mode is not supported for Embedded server';
}

plan tests => 15;

can_ok('DBD::MariaDB::db', '_async_read_ready', '_async_write_ready');
can_ok('DBD::MariaDB::st', '_async_read_ready', '_async_write_ready');

my @added;
my @removed;
$dbh->{Async} = 1;
$dbh->{AsyncWatcher} = {
    on_add    => sub { my ($fd, $mode) = @_; push @added,   [$fd, $mode]; },
    on_remove => sub { my ($fd)        = @_; push @removed, $fd; },
};

ok($dbh->{Async}, 'Async enabled on dbh');

my $sth = $dbh->prepare('SELECT SLEEP(0.2), 42');
ok($sth->{Async}, 'Async inherited by sth');

my $rv = $sth->execute();
is($rv, '0E0', 'non-blocking execute returns 0E0');
ok(DBI::is_wouldblock($sth), 'execute reports DBI::is_wouldblock($sth)');
is($sth->err, undef, 'would-block does not overload sth->err');
ok($sth->{AsyncWantRead}, 'AsyncWantRead is set on sth');
is(scalar @added, 1, 'AsyncWatcher on_add called once');
is($added[0][0], $dbh->mariadb_sockfd, 'on_add received mariadb_sockfd');
is($added[0][1], 'r', 'on_add received read mode');

my $res;
my $attempts = 0;
while (defined($res = $sth->_async_read_ready()) && !$res && $attempts < 100) {
    sleep(0.05);
    $attempts++;
}

ok(defined($res) && $res, '_async_read_ready finalized result');
ok(!$sth->{AsyncWantRead}, 'AsyncWantRead cleared after completion');
is(scalar @removed, 1, 'AsyncWatcher on_remove called once');
is($removed[0], $dbh->mariadb_sockfd, 'on_remove received mariadb_sockfd');

my $row = $sth->fetchrow_arrayref();
is($row->[1], 42, 'fetched expected value after _async_read_ready');

$sth->finish();
$dbh->disconnect();
