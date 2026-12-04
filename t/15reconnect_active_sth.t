use strict;
use warnings;

use Test::More;
use DBI;

use vars qw($test_dsn $test_user $test_password);
use lib 't', '.';
require 'lib.pl';

# A statement handle with an unfinished result set must not stay Active
# (and must not keep a pointer to the freed result set) after its database
# handle was disconnected and then reconnected implicitly. Destroying such a
# handle used to call mysql_fetch_row() on freed memory.

my $dbh = DbiTestConnect($test_dsn, $test_user, $test_password,
  { RaiseError => 1, PrintError => 0 });
$dbh->disconnect();

my @cases = (
  # [ mariadb_server_prepare, mariadb_use_result ]
  [ 0, 0 ],
  [ 0, 1 ],
  [ 1, 0 ],
);

plan tests => 8 * @cases;

for my $case (@cases) {
  my ($server_prepare, $use_result) = @$case;
  my $name = "server_prepare=$server_prepare use_result=$use_result";

  $dbh = DBI->connect($test_dsn, $test_user, $test_password,
    { RaiseError => 1, PrintError => 0, AutoCommit => 1, mariadb_auto_reconnect => 1 });

  ok($dbh->{Active}, "$name: connected");

  my $sth = $dbh->prepare("SELECT 1 UNION SELECT 2 UNION SELECT 3",
    { mariadb_server_prepare => $server_prepare });
  $sth->{mariadb_use_result} = $use_result;
  ok($sth->execute(), "$name: executed");
  ok($sth->fetchrow_arrayref(), "$name: fetched one row, result set left unfinished");
  ok($sth->{Active}, "$name: statement handle is active");

  {
    # DBI warns that disconnect invalidates an active statement handle
    local $SIG{__WARN__} = sub {};
    ok($dbh->disconnect(), "$name: disconnected");
  }

  ok($dbh->do("SELECT 1"), "$name: implicitly reconnected");

  ok(!$sth->{Active}, "$name: old statement handle is no longer active");

  undef $sth;
  pass("$name: destroying the old statement handle did not crash");

  $dbh->disconnect();
}
