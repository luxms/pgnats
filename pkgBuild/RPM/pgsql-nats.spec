%global         __brp_check_rpaths %{nil}
%define         _build_id_links    none
%define         debug_package      %{nil}

%{!?version:    %define version %{VERSION}}
%{!?release:    %define release %(date +%%Y%%m%%d)}
%{!?pg_ver:     %define pg_ver 15}

%if 0%{?redos}   == 07
%define          dist .redos%{redos_ver}
%endif
%{?is_opensuse: %define  dist       .mosos}

Name:           pgsql%{pg_ver}-nats
Summary:        NATS connect for PostgreSQL
Version:        %{version}
Release:        %{release}%{?dist}
Vendor:         YASP Ltd, Luxms Group
URL:            https://github.com/luxms/pgnats
License:        CorpGPL
SOURCE0:		pgsql-nats-v%{version}.tar.gz
BuildRequires:  cargo-pgrx openssl
%if !0%{?is_opensuse}
BuildRequires:  clang
%endif

%if 0%{?redos}
Requires:       postgresql%{pg_ver}-server
BuildRequires:  rust rustfmt cargo postgresql%{pg_ver}-devel
Disttag:        redos%{redos_ver}
%endif

%if 0%{?el8} || 0%{?el9} || 0%{?el10}
%if 0%{?pg_ver} < 17
Requires:       postgresql-server >= %{pg_ver} postgresql-server < %(echo $((%{pg_ver} + 1)))
BuildRequires:  postgresql-server-devel >= %{pg_ver} postgresql-server-devel < %(echo $((%{pg_ver} + 1)))
%else
Requires:       postgresql%{pg_ver}-server
BuildRequires:  postgresql%{pg_ver}-devel
%endif
BuildRequires:  rust rustfmt cargo
Disttag:        el%{rhel}
%endif

%if 0%{?is_opensuse}
# MosOS ships libclang 17; its default clang package still selects Clang 15.
BuildRequires:  clang17 libicu-devel
Requires:       postgresql%{pg_ver}-server
BuildRequires:  postgresql%{pg_ver}-server-devel
Disttag:        mosos
%endif

%description
NATS connect for PostgreSQL

%if 0%{?redos}
%package        -n pgpro%{pg_ver}-nats
Summary:        NATS connect for PostgresPro
Requires:       postgrespro-std-%{pg_ver}-server policycoreutils-python-utils
BuildRequires:  postgrespro-std-%{pg_ver}-devel
Provides:       pgpro%{pg_ver}-nats

%description    -n pgpro%{pg_ver}-nats
NATS connect for PostgresPRO

%package        -n pgpro%{pg_ver}ent-nats
Summary:        NATS connect for PostgresPro-ent
Requires:       postgrespro-ent-%{pg_ver}-server policycoreutils-python-utils
BuildRequires:  postgrespro-ent-%{pg_ver}-devel
Provides:       pgpro%{pg_ver}ent-nats

%description    -n pgpro%{pg_ver}ent-nats
NATS connect for PostgresPRO-ent
%endif

%prep
%{__mkdir_p} %{_builddir}/%{name}-%{version}
if [[ ! -f %{_builddir}/%{name}-%{version}/Cargo.toml ]]; then
  %{__tar} -zxf %{SOURCE0} -C %{_builddir}/%{name}-%{version} --strip-components 1
fi

%install
cd %{_builddir}/%{name}-%{version}

%if 0%{?el8} || 0%{?el9} || 0%{?el10}

%if 0%{?pg_ver} < 17
bash pkgBuild/package.sh postgresql %{pg_ver} /usr/bin/pg_server_config target/packages/postgresql-pg%{pg_ver}
%else
bash pkgBuild/package.sh postgresql %{pg_ver} /usr/pgsql-%{pg_ver}/bin/pg_config target/packages/postgresql-pg%{pg_ver}
%endif

%{__mv} target/packages/postgresql-pg%{pg_ver}/* %{buildroot}/
%endif

%if 0%{?redos}
bash pkgBuild/package.sh postgresql %{pg_ver} /usr/pgsql-%{pg_ver}/bin/pg_config target/packages/postgresql-pg%{pg_ver}
%{__mkdir_p} %{buildroot}/usr/pgsql-%{pg_ver}/lib %{buildroot}/usr/pgsql-%{pg_ver}/share/extension
%{__mv} target/packages/postgresql-pg%{pg_ver}/usr/pgsql-%{pg_ver}/lib/* %{buildroot}/usr/pgsql-%{pg_ver}/lib/
%{__mv} target/packages/postgresql-pg%{pg_ver}/usr/pgsql-%{pg_ver}/share/extension/* %{buildroot}/usr/pgsql-%{pg_ver}/share/extension/

bash pkgBuild/package.sh pgpro-std %{pg_ver} /opt/pgpro/std-%{pg_ver}/bin/pg_config target/packages/pgpro-std-pg%{pg_ver}
%{__mkdir_p} %{buildroot}/opt/pgpro/std-%{pg_ver}/lib %{buildroot}/opt/pgpro/std-%{pg_ver}/share/extension
%{__mv} target/packages/pgpro-std-pg%{pg_ver}/opt/pgpro/std-%{pg_ver}/lib/* %{buildroot}/opt/pgpro/std-%{pg_ver}/lib/
%{__mv} target/packages/pgpro-std-pg%{pg_ver}/opt/pgpro/std-%{pg_ver}/share/extension/* %{buildroot}/opt/pgpro/std-%{pg_ver}/share/extension/

bash pkgBuild/package.sh pgpro-ent %{pg_ver} /opt/pgpro/ent-%{pg_ver}/bin/pg_config target/packages/pgpro-ent-pg%{pg_ver}
%{__mkdir_p} %{buildroot}/opt/pgpro/ent-%{pg_ver}/lib %{buildroot}/opt/pgpro/ent-%{pg_ver}/share/extension
%{__mv} target/packages/pgpro-ent-pg%{pg_ver}/opt/pgpro/ent-%{pg_ver}/lib/* %{buildroot}/opt/pgpro/ent-%{pg_ver}/lib/
%{__mv} target/packages/pgpro-ent-pg%{pg_ver}/opt/pgpro/ent-%{pg_ver}/share/extension/* %{buildroot}/opt/pgpro/ent-%{pg_ver}/share/extension/
%endif

%if 0%{?is_opensuse}
bash pkgBuild/package.sh postgresql %{pg_ver} /usr/lib/postgresql%{pg_ver}/bin/pg_config target/packages/postgresql-pg%{pg_ver}
%{__mkdir_p} %{buildroot}/usr/lib/postgresql%{pg_ver}/lib64 %{buildroot}/usr/share/postgresql%{pg_ver}/extension
%{__mv} target/packages/postgresql-pg%{pg_ver}/usr/lib/postgresql%{pg_ver}/lib64/* %{buildroot}/usr/lib/postgresql%{pg_ver}/lib64/
%{__mv} target/packages/postgresql-pg%{pg_ver}/usr/share/postgresql%{pg_ver}/extension/* %{buildroot}/usr/share/postgresql%{pg_ver}/extension/
%endif


%files
%if 0%{?el8} || 0%{?el9} || 0%{?el10}

%if 0%{?pg_ver} < 17
/usr/lib64/pgsql
/usr/share/pgsql/extension
%else
/usr/pgsql-%{pg_ver}/lib
/usr/pgsql-%{pg_ver}/share/extension
%endif

%endif

%if 0%{?redos}
/usr/pgsql-%{pg_ver}/lib/
/usr/pgsql-%{pg_ver}/share/extension

%files -n pgpro%{pg_ver}-nats
/opt/pgpro/std-%{pg_ver}/lib/
/opt/pgpro/std-%{pg_ver}/share/extension

%files -n pgpro%{pg_ver}ent-nats
/opt/pgpro/ent-%{pg_ver}/lib/
/opt/pgpro/ent-%{pg_ver}/share/extension
%endif

%if 0%{?is_opensuse}
/usr/lib/postgresql%{pg_ver}/lib64
/usr/share/postgresql%{pg_ver}/extension
%endif

%changelog
* Mon Mar 02 2026 Vladislav Semikin <repo@luxms.com>
- add Rocky10 condition
* Thu Mar 06 2025 Dmitriy Kovyarov <dmitrii.koviarov@yasp.ru>
- Initial Package.
