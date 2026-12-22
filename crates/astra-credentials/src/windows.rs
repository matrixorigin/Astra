//! Windows credential-file security using native ACLs and atomic replacement.

use std::{
    ffi::c_void,
    fs::{File, OpenOptions},
    io,
    os::windows::{
        ffi::OsStrExt,
        fs::{MetadataExt, OpenOptionsExt},
        io::{AsRawHandle, FromRawHandle},
    },
    path::{Component, Path},
    ptr,
};

type Handle = *mut c_void;
type Sid = *mut c_void;
type Acl = *mut c_void;
type SecurityDescriptor = *mut c_void;

#[repr(C)]
struct SidAndAttributes {
    sid: Sid,
    attributes: u32,
}

#[repr(C)]
struct TokenUser {
    user: SidAndAttributes,
}

#[repr(C)]
struct AclSizeInformation {
    ace_count: u32,
    acl_bytes_in_use: u32,
    acl_bytes_free: u32,
}

#[repr(C)]
struct AceHeader {
    ace_type: u8,
    ace_flags: u8,
    ace_size: u16,
}

#[repr(C)]
struct AccessAllowedAce {
    header: AceHeader,
    mask: u32,
    sid_start: u32,
}

#[repr(C)]
struct SecurityAttributes {
    length: u32,
    descriptor: SecurityDescriptor,
    inherit_handle: i32,
}

#[link(name = "advapi32")]
unsafe extern "system" {
    fn OpenProcessToken(process: Handle, access: u32, token: *mut Handle) -> i32;
    fn GetTokenInformation(
        token: Handle,
        class: i32,
        information: *mut c_void,
        length: u32,
        return_length: *mut u32,
    ) -> i32;
    fn ConvertSidToStringSidW(sid: Sid, value: *mut *mut u16) -> i32;
    fn ConvertStringSecurityDescriptorToSecurityDescriptorW(
        value: *const u16,
        revision: u32,
        descriptor: *mut SecurityDescriptor,
        size: *mut u32,
    ) -> i32;
    fn GetSecurityDescriptorDacl(
        descriptor: SecurityDescriptor,
        present: *mut i32,
        dacl: *mut Acl,
        defaulted: *mut i32,
    ) -> i32;
    fn GetSecurityDescriptorControl(
        descriptor: SecurityDescriptor,
        control: *mut u16,
        revision: *mut u32,
    ) -> i32;
    #[cfg(test)]
    fn SetNamedSecurityInfoW(
        name: *const u16,
        object_type: i32,
        security_info: u32,
        owner: Sid,
        group: Sid,
        dacl: Acl,
        sacl: Acl,
    ) -> u32;
    fn GetSecurityInfo(
        handle: Handle,
        object_type: i32,
        security_info: u32,
        owner: *mut Sid,
        group: *mut Sid,
        dacl: *mut Acl,
        sacl: *mut Acl,
        descriptor: *mut SecurityDescriptor,
    ) -> u32;
    fn GetNamedSecurityInfoW(
        name: *const u16,
        object_type: i32,
        security_info: u32,
        owner: *mut Sid,
        group: *mut Sid,
        dacl: *mut Acl,
        sacl: *mut Acl,
        descriptor: *mut SecurityDescriptor,
    ) -> u32;
    fn GetAclInformation(acl: Acl, information: *mut c_void, length: u32, class: i32) -> i32;
    fn GetAce(acl: Acl, index: u32, ace: *mut *mut c_void) -> i32;
}

#[link(name = "kernel32")]
unsafe extern "system" {
    fn GetCurrentProcess() -> Handle;
    fn CloseHandle(handle: Handle) -> i32;
    fn LocalFree(memory: *mut c_void) -> *mut c_void;
    fn MoveFileExW(existing: *const u16, new: *const u16, flags: u32) -> i32;
    fn CreateFileW(
        path: *const u16,
        access: u32,
        share: u32,
        attributes: *const SecurityAttributes,
        disposition: u32,
        flags: u32,
        template: Handle,
    ) -> Handle;
    fn CreateDirectoryW(path: *const u16, attributes: *const SecurityAttributes) -> i32;
    fn GetFileAttributesW(path: *const u16) -> u32;
}

const GENERIC_READ: u32 = 0x8000_0000;
const GENERIC_WRITE: u32 = 0x4000_0000;
const FILE_SHARE_ALL: u32 = 0x0007;
const CREATE_NEW: u32 = 1;
const FILE_FLAG_OPEN_REPARSE_POINT: u32 = 0x0020_0000;
const TOKEN_QUERY: u32 = 0x0008;
const TOKEN_USER: i32 = 1;
const SDDL_REVISION_1: u32 = 1;
const SE_FILE_OBJECT: i32 = 1;
const DACL_SECURITY_INFORMATION: u32 = 0x0004;
#[cfg(test)]
const PROTECTED_DACL_SECURITY_INFORMATION: u32 = 0x8000_0000;
const SE_DACL_PROTECTED: u16 = 0x1000;
const FILE_ATTRIBUTE_DIRECTORY: u32 = 0x0010;
const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0400;
const INVALID_FILE_ATTRIBUTES: u32 = 0xffff_ffff;
const MOVEFILE_REPLACE_EXISTING: u32 = 1;
const MOVEFILE_WRITE_THROUGH: u32 = 8;
const ACL_SIZE_INFORMATION: i32 = 2;
const ACCESS_ALLOWED_ACE_TYPE: u8 = 0;
const OBJECT_INHERIT_ACE: u8 = 0x01;
const CONTAINER_INHERIT_ACE: u8 = 0x02;
const INHERIT_ONLY_ACE: u8 = 0x08;
const INHERITED_ACE: u8 = 0x10;
const GENERIC_ALL: u32 = 0x1000_0000;
const FILE_ALL_ACCESS: u32 = 0x001f_01ff;
const SYSTEM_SID: &str = "S-1-5-18";

struct OwnedHandle(Handle);

impl Drop for OwnedHandle {
    fn drop(&mut self) {
        // SAFETY: this handle is returned by OpenProcessToken and closed once.
        unsafe { CloseHandle(self.0) };
    }
}

struct LocalMemory(*mut c_void);

impl Drop for LocalMemory {
    fn drop(&mut self) {
        // SAFETY: this pointer is returned by a Win32 LocalAlloc-compatible API.
        unsafe { LocalFree(self.0) };
    }
}

fn wide(value: &Path) -> Vec<u16> {
    value.as_os_str().encode_wide().chain(Some(0)).collect()
}

fn last_error(context: &str) -> String {
    format!("{context}: {}", io::Error::last_os_error())
}

fn attributes(path: &Path) -> Result<u32, String> {
    let value = wide(path);
    // SAFETY: value is a live NUL-terminated UTF-16 path.
    let attributes = unsafe { GetFileAttributesW(value.as_ptr()) };
    if attributes == INVALID_FILE_ATTRIBUTES {
        return Err(last_error("cannot inspect MOI credential path"));
    }
    Ok(attributes)
}

fn sid_to_string(sid: Sid) -> Result<String, String> {
    let mut value: *mut u16 = ptr::null_mut();
    // SAFETY: sid points to a live Windows SID owned by the caller.
    if unsafe { ConvertSidToStringSidW(sid, &mut value) } == 0 {
        return Err(last_error("cannot format Windows SID"));
    }
    let value = LocalMemory(value.cast());
    let mut length = 0;
    // SAFETY: value points to a NUL-terminated SID string owned by LocalMemory.
    while unsafe { *value.0.cast::<u16>().add(length) } != 0 {
        length += 1;
        if length > 32768 {
            return Err("invalid Windows SID".into());
        }
    }
    // SAFETY: the slice covers exactly the initialized characters before NUL.
    let text = unsafe { std::slice::from_raw_parts(value.0.cast::<u16>(), length) };
    Ok(String::from_utf16_lossy(text))
}

fn current_user_sid() -> Result<String, String> {
    let mut token = ptr::null_mut();
    // SAFETY: GetCurrentProcess returns a process pseudo-handle and token is valid.
    if unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut token) } == 0 {
        return Err(last_error("cannot open Windows user token"));
    }
    let token = OwnedHandle(token);
    let mut needed = 0;
    // SAFETY: the first call only obtains the required TokenUser buffer size.
    unsafe { GetTokenInformation(token.0, TOKEN_USER, ptr::null_mut(), 0, &mut needed) };
    if needed == 0 {
        return Err(last_error("cannot size Windows user token"));
    }
    // u64 storage guarantees suitable alignment for TOKEN_USER on Windows.
    let mut buffer = vec![0_u64; (needed as usize + 7) / 8];
    let length = (buffer.len() * 8) as u32;
    // SAFETY: buffer is writable, aligned and at least `needed` bytes long.
    if unsafe {
        GetTokenInformation(
            token.0,
            TOKEN_USER,
            buffer.as_mut_ptr().cast(),
            length,
            &mut needed,
        )
    } == 0
    {
        return Err(last_error("cannot read Windows user token"));
    }
    // SAFETY: Windows returned a valid TOKEN_USER in the aligned buffer.
    let user = unsafe { &*buffer.as_ptr().cast::<TokenUser>() };
    sid_to_string(user.user.sid)
}

fn descriptor_dacl(descriptor: SecurityDescriptor) -> Result<Acl, String> {
    let mut present = 0;
    let mut defaulted = 0;
    let mut dacl = ptr::null_mut();
    // SAFETY: descriptor remains alive for the returned DACL pointer's use.
    if unsafe { GetSecurityDescriptorDacl(descriptor, &mut present, &mut dacl, &mut defaulted) }
        == 0
    {
        return Err(last_error("cannot inspect MOI credential ACL"));
    }
    if present == 0 || dacl.is_null() {
        return Err("MOI credential directory has no protected ACL".into());
    }
    Ok(dacl)
}

fn read_dacl(path: &Path) -> Result<(LocalMemory, Acl), String> {
    let name = wide(path);
    let mut descriptor = ptr::null_mut();
    // SAFETY: all optional output pointers are null and descriptor is valid.
    let status = unsafe {
        GetNamedSecurityInfoW(
            name.as_ptr(),
            SE_FILE_OBJECT,
            DACL_SECURITY_INFORMATION,
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
            &mut descriptor,
        )
    };
    if status != 0 {
        return Err(format!(
            "cannot read MOI credential ACL: {}",
            io::Error::from_raw_os_error(status as i32)
        ));
    }
    let descriptor = LocalMemory(descriptor);
    let dacl = descriptor_dacl(descriptor.0)?;
    Ok((descriptor, dacl))
}

fn validate_dacl_entries(dacl: Acl, require_directory: bool) -> Result<(), String> {
    let mut information = AclSizeInformation {
        ace_count: 0,
        acl_bytes_in_use: 0,
        acl_bytes_free: 0,
    };
    // SAFETY: information is writable and has the exact required size.
    if unsafe {
        GetAclInformation(
            dacl,
            &mut information as *mut AclSizeInformation as *mut c_void,
            std::mem::size_of::<AclSizeInformation>() as u32,
            ACL_SIZE_INFORMATION,
        )
    } == 0
    {
        return Err(last_error("cannot inspect MOI credential ACL entries"));
    }
    if information.ace_count == 0 || information.ace_count > 16 {
        return Err("MOI credential ACL has an invalid entry count".into());
    }
    let expected = [current_user_sid()?, SYSTEM_SID.to_owned()];
    let mut coverage = vec![(false, false); expected.len()];
    for index in 0..information.ace_count {
        let mut ace_pointer = ptr::null_mut();
        // SAFETY: dacl is live and index is below its reported ACE count.
        if unsafe { GetAce(dacl, index, &mut ace_pointer) } == 0 || ace_pointer.is_null() {
            return Err(last_error("cannot read MOI credential ACL entry"));
        }
        // SAFETY: ACCESS_ALLOWED_ACE shares its header and SID offset with this layout.
        let ace = unsafe { &*ace_pointer.cast::<AccessAllowedAce>() };
        let flags = ace.header.ace_flags;
        if ace.header.ace_type != ACCESS_ALLOWED_ACE_TYPE
            || (require_directory && flags & INHERITED_ACE != 0)
        {
            return Err("MOI credential ACL contains an invalid entry".into());
        }
        if ace.mask & GENERIC_ALL == 0 && ace.mask & FILE_ALL_ACCESS != FILE_ALL_ACCESS {
            return Err("MOI credential ACL entry does not grant full access".into());
        }
        let sid = sid_to_string(&ace.sid_start as *const u32 as Sid)?;
        let Some(index) = expected.iter().position(|expected| expected == &sid) else {
            return Err("MOI credential ACL grants access to an unexpected SID".into());
        };
        let (directory, children) = &mut coverage[index];
        if flags & INHERIT_ONLY_ACE == 0 {
            *directory = true;
        }
        if flags & (OBJECT_INHERIT_ACE | CONTAINER_INHERIT_ACE)
            == (OBJECT_INHERIT_ACE | CONTAINER_INHERIT_ACE)
        {
            *children = true;
        }
    }
    if coverage
        .iter()
        .any(|(directory, children)| !directory || (require_directory && !children))
    {
        return Err("MOI credential ACL does not cover the current user and SYSTEM".into());
    }
    Ok(())
}

fn validate_directory_acl(path: &Path) -> Result<(), String> {
    let (descriptor, dacl) = read_dacl(path)?;
    let mut control = 0;
    let mut revision = 0;
    // SAFETY: descriptor is a live security descriptor returned by Windows.
    if unsafe { GetSecurityDescriptorControl(descriptor.0, &mut control, &mut revision) } == 0 {
        return Err(last_error("cannot inspect MOI credential ACL control"));
    }
    if control & SE_DACL_PROTECTED == 0 {
        return Err("MOI credential directory ACL must be protected".into());
    }
    validate_dacl_entries(dacl, true)
}

fn validate_directory_path(path: &Path) -> Result<(), String> {
    if !path.is_absolute()
        || path.parent().is_none()
        || path
            .components()
            .any(|component| matches!(component, Component::ParentDir))
    {
        return Err(
            "MOI auth directory must be an absolute, non-root path without parent traversal".into(),
        );
    }
    Ok(())
}

pub(super) fn validate_directory(path: &Path) -> Result<(), String> {
    validate_directory_path(path)?;
    let attributes = attributes(path)?;
    if attributes & FILE_ATTRIBUTE_DIRECTORY == 0 || attributes & FILE_ATTRIBUTE_REPARSE_POINT != 0
    {
        return Err("MOI auth directory must be a real directory, not a reparse point".into());
    }
    validate_directory_acl(path)
}

pub(super) fn prepare_directory(path: &Path) -> Result<(), String> {
    validate_directory_path(path)?;
    let sid = current_user_sid()?;
    let sddl = format!("D:P(A;OICI;FA;;;{sid})(A;OICI;FA;;;SY)");
    let descriptor = security_descriptor(&sddl)?;
    let attributes = SecurityAttributes {
        length: std::mem::size_of::<SecurityAttributes>() as u32,
        descriptor: descriptor.0,
        inherit_handle: 0,
    };
    let name = wide(path);
    // SAFETY: the path, security descriptor and attributes outlive the call.
    // CreateDirectoryW applies the ACL when creating the directory and leaves
    // existing filesystem objects untouched.
    if unsafe { CreateDirectoryW(name.as_ptr(), &attributes) } == 0 {
        let error = io::Error::last_os_error();
        if error.kind() != io::ErrorKind::AlreadyExists {
            return Err(format!("cannot create MOI auth directory: {error}"));
        }
    }
    validate_directory(path)
}

fn security_descriptor(sddl: &str) -> Result<LocalMemory, String> {
    let sddl: Vec<u16> = std::ffi::OsStr::new(sddl)
        .encode_wide()
        .chain(Some(0))
        .collect();
    let mut descriptor = ptr::null_mut();
    // SAFETY: sddl is NUL-terminated and descriptor receives a LocalAlloc value.
    if unsafe {
        ConvertStringSecurityDescriptorToSecurityDescriptorW(
            sddl.as_ptr(),
            SDDL_REVISION_1,
            &mut descriptor,
            ptr::null_mut(),
        )
    } == 0
    {
        return Err(last_error("cannot create MOI credential ACL"));
    }
    Ok(LocalMemory(descriptor))
}

#[cfg(test)]
fn set_acl_from_sddl(path: &Path, sddl: &str) -> Result<(), String> {
    let descriptor = security_descriptor(sddl)?;
    let dacl = descriptor_dacl(descriptor.0)?;
    let name = wide(path);
    // SAFETY: name, descriptor and DACL remain alive throughout this call.
    let status = unsafe {
        SetNamedSecurityInfoW(
            name.as_ptr(),
            SE_FILE_OBJECT,
            DACL_SECURITY_INFORMATION | PROTECTED_DACL_SECURITY_INFORMATION,
            ptr::null_mut(),
            ptr::null_mut(),
            dacl,
            ptr::null_mut(),
        )
    };
    if status != 0 {
        return Err(format!(
            "cannot secure MOI auth directory: {}",
            io::Error::from_raw_os_error(status as i32)
        ));
    }
    Ok(())
}

fn validate_private_file(file: &File) -> Result<(), String> {
    let metadata = file
        .metadata()
        .map_err(|_| "cannot inspect MOI credential file")?;
    if !metadata.is_file() || metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
        return Err("credential file must be a regular file and not a reparse point".into());
    }
    let mut descriptor = ptr::null_mut();
    // SAFETY: file owns a live handle and descriptor receives a LocalAlloc value.
    let status = unsafe {
        GetSecurityInfo(
            file.as_raw_handle(),
            SE_FILE_OBJECT,
            DACL_SECURITY_INFORMATION,
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
            &mut descriptor,
        )
    };
    if status != 0 {
        return Err(format!(
            "cannot read credential file ACL: {}",
            io::Error::from_raw_os_error(status as i32)
        ));
    }
    let descriptor = LocalMemory(descriptor);
    validate_dacl_entries(descriptor_dacl(descriptor.0)?, false)
}

pub(super) fn create_private_file(path: &Path) -> io::Result<File> {
    let sid = current_user_sid().map_err(io::Error::other)?;
    let descriptor = security_descriptor(&format!("D:P(A;;FA;;;{sid})(A;;FA;;;SY)"))
        .map_err(io::Error::other)?;
    let attributes = SecurityAttributes {
        length: std::mem::size_of::<SecurityAttributes>() as u32,
        descriptor: descriptor.0,
        inherit_handle: 0,
    };
    let name = wide(path);
    // SAFETY: path, descriptor and attributes outlive the call. CREATE_NEW
    // leaves existing file objects untouched.
    let handle = unsafe {
        CreateFileW(
            name.as_ptr(),
            GENERIC_READ | GENERIC_WRITE,
            FILE_SHARE_ALL,
            &attributes,
            CREATE_NEW,
            FILE_FLAG_OPEN_REPARSE_POINT,
            ptr::null_mut(),
        )
    };
    if handle == (-1_isize) as Handle {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: CreateFileW returned an owned, valid handle.
    let file = unsafe { File::from_raw_handle(handle) };
    validate_private_file(&file).map_err(io::Error::other)?;
    Ok(file)
}

pub(super) fn open_private_file(path: &Path, create: bool) -> io::Result<File> {
    if create {
        match create_private_file(path) {
            Ok(file) => return Ok(file),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(error),
        }
    }
    let file = OpenOptions::new()
        .read(true)
        .write(create)
        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
        .open(path)?;
    validate_private_file(&file).map_err(io::Error::other)?;
    Ok(file)
}

pub(super) fn replace_file(source: &Path, destination: &Path) -> io::Result<()> {
    let source = wide(source);
    let destination = wide(destination);
    // SAFETY: both UTF-16 paths are NUL-terminated and live for the call.
    if unsafe {
        MoveFileExW(
            source.as_ptr(),
            destination.as_ptr(),
            MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH,
        )
    } == 0
    {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn windows_profile_store_protects_credentials_under_a_shared_directory() {
        let root = tempfile::tempdir().unwrap();
        let sid = current_user_sid().unwrap();
        let shared_acl = format!("D:P(A;OICI;FA;;;{sid})(A;OICI;FA;;;SY)(A;OICI;FR;;;WD)");
        set_acl_from_sddl(root.path(), &shared_acl).unwrap();
        assert!(validate_directory(root.path()).is_err());

        let path = root.path().join("credentials.json");
        let store = crate::CredentialStore::with_path(path.clone());
        store
            .mutate(|data| data.current_profile = Some("fixture".into()))
            .unwrap();
        assert_eq!(
            store.load().unwrap().current_profile.as_deref(),
            Some("fixture")
        );
        let (_, durable) = store
            .try_mutate_durable(|data| data.current_profile = Some("updated".into()))
            .unwrap();
        assert!(durable);
        assert_eq!(
            store.load().unwrap().current_profile.as_deref(),
            Some("updated")
        );
        assert!(validate_directory(root.path()).is_err());

        let unsafe_acl = format!("D:P(A;;FA;;;{sid})(A;;FA;;;SY)(A;;FR;;;WD)");
        set_acl_from_sddl(&path, &unsafe_acl).unwrap();
        assert!(store.load().is_err());
        assert!(store.try_load_leased().is_err());
        assert!(
            store
                .mutate(|_| panic!("must not mutate an insecure store"))
                .is_err()
        );
    }

    #[test]
    fn windows_extra_aces_are_rejected_for_directory_and_file() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("auth");
        prepare_directory(&root).unwrap();
        prepare_directory(&root).unwrap();
        let file = root.join("auth.json");
        {
            create_private_file(&file).unwrap();
        }

        let sid = current_user_sid().unwrap();
        let sddl = format!("D:P(A;OICI;FA;;;{sid})(A;OICI;FA;;;SY)(A;OICI;FA;;;BA)");
        set_acl_from_sddl(&root, &sddl).unwrap();
        assert!(prepare_directory(&root).is_err());
        assert!(validate_directory(&root).is_err());

        let file_sddl = format!("D:P(A;;FA;;;{sid})(A;;FA;;;SY)(A;;FA;;;BA)");
        set_acl_from_sddl(&file, &file_sddl).unwrap();
        assert!(open_private_file(&file, false).is_err());
    }
}
