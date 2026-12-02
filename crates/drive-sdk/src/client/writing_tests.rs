use std::fs::read_to_string;
use std::path::Path;
use std::time::{Duration, UNIX_EPOCH};

use lets_expect::lets_expect;

use super::create_request;
use super::writing::{
    PARENT_NOT_FOUND_MESSAGE, available_name_error, available_name_request, check_node_results,
    create_folder_error, create_folder_request, format_modification_time, media_type, move_error,
    move_node_request, trash_error, trash_request, upload_file_error, upload_file_request,
    upload_from_file_request, upload_revision_error, upload_revision_request,
};
use crate::Error;
use crate::bridge::{INVALID_NAME_MESSAGES, error_from_sdk};
use crate::proto::request::Payload;
use crate::proto::{AvailableNameTarget, Error as SdkError, ErrorDomain, NodeResultPair};

fn sdk_error(
    domain: ErrorDomain,
    kind: &str,
    message: &str,
    primary_code: Option<i64>,
    secondary_code: Option<i64>,
) -> SdkError {
    SdkError {
        r#type: Some(kind.into()),
        message: Some(message.into()),
        domain: Some(domain.into()),
        primary_code,
        secondary_code,
        ..SdkError::default()
    }
}

fn library(kind: &str, message: &str, code: Option<i64>) -> Error {
    Error::Library {
        kind: kind.into(),
        message: message.into(),
        code,
    }
}

fn pair(error: Option<SdkError>) -> NodeResultPair {
    NodeResultPair {
        node_uid: Some("vol~link".into()),
        error,
    }
}

/// Strings matched in error mapping and draft cleanup that are no longer present in the pinned SDK source.
fn missing_sdk_markers() -> Vec<&'static str> {
    let sdk = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../vendor/sdk/client/cs/src");
    let sources: String = [
        "Proton.Drive.Sdk/NodeWithSameNameExistsException.cs",
        "Proton.Drive.Sdk/Nodes/RevisionDraftConflictException.cs",
        "Proton.Drive.Sdk/Nodes/ParentFolderNotFoundException.cs",
        "Proton.Drive.Sdk/Nodes/NodeNotFoundException.cs",
        "Proton.Drive.Sdk/Nodes/FolderOperations.cs",
        "Proton.Drive.Sdk/Nodes/NodeOperations.cs",
        "Proton.Drive.Sdk/Api/DriveApiResponseCodes.cs",
        "Proton.Drive.Sdk/Nodes/Upload/NewFileDraftProvider.cs",
        "Proton.Drive.Sdk/Nodes/Upload/NewRevisionDraftProvider.cs",
        "Proton.Drive.Sdk/Api/Files/SmallRevisionUploadBackend.cs",
        "Proton.Drive.Sdk/Nodes/Move/NodeMoveOperation.cs",
        "Proton.Drive.Sdk.CExports/InteropProtonDriveClient.cs",
    ]
    .into_iter()
    .map(|file| read_to_string(sdk.join(file)).expect("run scripts/build-sdk.sh"))
    .collect();

    let markers = [
        "class NodeWithSameNameExistsException",
        "class RevisionDraftConflictException",
        "class ParentFolderNotFoundException",
        "class NodeNotFoundException",
        PARENT_NOT_FOUND_MESSAGE,
        INVALID_NAME_MESSAGES[0],
        "MaxNodeNameLength = 255",
        "$\"Name must be {MaxNodeNameLength} characters long at most\"",
        "InvalidValue = 2001",
        "AlreadyExists = 2500",
        "DoesNotExist = 2501",
        "catch (ProtonApiException<DetailedApiResponse> e) when (e.Code is DriveApiResponseCodes.AlreadyExists)",
        "throw new RevisionDraftConflictException(",
        "throw new NodeWithSameNameExistsException(",
        "throw new NodeNotFoundException(uid)",
        "conflict.DraftClientUid == _client.Uid",
        "request.ClientOptions.HasUid ? request.ClientOptions.Uid : null",
    ];
    markers
        .into_iter()
        .filter(|marker| !sources.contains(marker))
        .collect()
}

fn create_request_uid(uid: Option<&str>) -> Option<String> {
    let Payload::DriveClientCreate(request) =
        create_request("https://mail.proton.me/api", None, &[1; 32], uid)
    else {
        panic!("unexpected payload");
    };
    request.client_options.and_then(|options| options.uid)
}

#[derive(Debug, PartialEq, Eq)]
struct UploadFileFields {
    client_handle: Option<i64>,
    parent: Option<String>,
    name: Option<String>,
    media_type: Option<String>,
    size: Option<i64>,
    modified: Option<String>,
    override_draft: Option<bool>,
    token: Option<i64>,
}

fn upload_file_fields() -> UploadFileFields {
    let time = UNIX_EPOCH + Duration::new(1_700_000_000, 123_456_789);
    let Payload::DriveClientGetFileUploader(request) = upload_file_request(
        Some(7),
        "vol~parent",
        "notes.txt",
        "text/plain",
        42,
        Some(time),
        9,
    ) else {
        panic!("unexpected payload");
    };
    UploadFileFields {
        client_handle: request.client_handle,
        parent: request.parent_folder_uid,
        name: request.name,
        media_type: request.media_type,
        size: request.size,
        modified: request.last_modification_time,
        override_draft: request.override_existing_draft_by_other_client,
        token: request.cancellation_token_source_handle,
    }
}

#[derive(Debug, PartialEq, Eq)]
struct UploadRevisionFields {
    client_handle: Option<i64>,
    revision: Option<String>,
    size: Option<i64>,
    modified: Option<String>,
    token: Option<i64>,
}

fn upload_revision_fields() -> UploadRevisionFields {
    let Payload::DriveClientGetFileRevisionUploader(request) =
        upload_revision_request(Some(7), "vol~file~rev", 99, None, 11)
    else {
        panic!("unexpected payload");
    };
    UploadRevisionFields {
        client_handle: request.client_handle,
        revision: request.current_active_revision_uid,
        size: request.size,
        modified: request.last_modification_time,
        token: request.cancellation_token_source_handle,
    }
}

fn upload_from_file_fields() -> (Option<i64>, Option<String>, bool, Option<i64>) {
    let Payload::UploadFromFile(request) = upload_from_file_request(13, "/tmp/a.data", 17) else {
        panic!("unexpected payload");
    };
    (
        request.uploader_handle,
        request.file_path,
        request.progress_action.unwrap_or_default() != 0,
        request.cancellation_token_source_handle,
    )
}

fn create_folder_fields() -> (Option<i64>, Option<String>, Option<String>, Option<i64>) {
    let Payload::DriveClientCreateFolder(request) =
        create_folder_request(Some(3), "vol~parent", "docs", 5)
    else {
        panic!("unexpected payload");
    };
    (
        request.client_handle,
        request.parent_folder_uid,
        request.folder_name,
        request.cancellation_token_source_handle,
    )
}

#[derive(Debug, PartialEq, Eq)]
struct MoveNodeFields {
    client_handle: Option<i64>,
    target_parent: Option<String>,
    count: usize,
    node: Option<String>,
    current_parent: Option<String>,
    current_name: Option<String>,
    target_name: Option<String>,
}

fn move_node_fields() -> MoveNodeFields {
    let Payload::DriveClientMoveNodes(request) =
        move_node_request(Some(3), "vol~n", "vol~old", "before", "vol~new", "after", 5)
    else {
        panic!("unexpected payload");
    };
    let item = request.items.first().cloned().unwrap();
    MoveNodeFields {
        client_handle: request.client_handle,
        target_parent: request.target_parent_folder_uid,
        count: request.items.len(),
        node: item.node_uid,
        current_parent: item.current_parent_uid,
        current_name: item.current_name,
        target_name: item.target_name,
    }
}

fn trash_fields() -> (Option<i64>, Vec<String>, bool, Option<i64>) {
    let Payload::DriveClientTrashNodes(request) = trash_request(Some(3), "vol~n", 5) else {
        panic!("unexpected payload");
    };
    (
        request.client_handle,
        request.node_uids,
        request.yield_action.unwrap_or_default() != 0,
        request.cancellation_token_source_handle,
    )
}

#[derive(Debug, PartialEq, Eq)]
struct AvailableNameFields {
    client_handle: Option<i64>,
    parent: Option<String>,
    name: Option<String>,
    target: Option<i32>,
    token: Option<i64>,
}

fn available_name_fields() -> AvailableNameFields {
    let Payload::DriveClientGetAvailableName(request) =
        available_name_request(Some(3), "vol~parent", "file (conflict).txt", 5)
    else {
        panic!("unexpected payload");
    };
    AvailableNameFields {
        client_handle: request.client_handle,
        parent: request.parent_folder_uid,
        name: request.name,
        target: request.target,
        token: request.cancellation_token_source_handle,
    }
}

lets_expect! {
    expect(error_from_sdk(error)) as a_sdk_error {
        when it_is_a_name_collision {
            let error = sdk_error(ErrorDomain::BusinessLogic, "NodeWithSameNameExistsException", "exists", Some(2500), None);
            to match_pattern!(Error::NameExists)
        }

        when it_is_a_revision_draft_conflict {
            let error = sdk_error(ErrorDomain::Undefined, "RevisionDraftConflictException", "conflict", None, None);
            to match_pattern!(Error::RevisionConflict)
        }

        when the_parent_folder_is_missing {
            let error = sdk_error(ErrorDomain::Undefined, "ParentFolderNotFoundException", "missing", Some(2501), None);
            to match_pattern!(Error::ParentMissing)
        }

        when the_name_is_empty {
            let error = sdk_error(ErrorDomain::Undefined, "ValidationException", "Name must not be empty", None, None);
            to match_pattern!(Error::InvalidName(_))
        }

        when the_name_is_too_long {
            let error = sdk_error(ErrorDomain::Undefined, "ValidationException", "Name must be 255 characters long at most", None, None);
            to match_pattern!(Error::InvalidName(_))
        }

        when it_is_an_unrelated_validation_error {
            let error = sdk_error(ErrorDomain::Undefined, "ValidationException", "Device not found", None, None);
            to match_pattern!(Error::Library { .. })
        }

        when the_network_is_unreachable {
            let error = sdk_error(ErrorDomain::Network, "cloud-chamber", "dns error", None, None);
            to match_pattern!(Error::Network(_))
        }

        when the_transport_dropped_without_a_status {
            let error = sdk_error(ErrorDomain::Transport, "HttpRequestException", "connection reset", Some(1), Some(0));
            to match_pattern!(Error::Network(_))
        }

        when the_transport_returned_an_http_error {
            let error = sdk_error(ErrorDomain::Transport, "HttpRequestException", "server error", Some(1), Some(500));
            to match_pattern!(Error::Library { .. })
        }
    }

    expect(upload_file_error(error)) as a_new_file_upload_error {
        when(error = library("NodeNotFoundException", "missing", Some(2501))) as the_parent_is_not_found to match_pattern!(Error::ParentMissing)
        when(error = library("ProtonApiException<DetailedApiResponse>", "missing", Some(2501))) as the_server_reports_missing to match_pattern!(Error::ParentMissing)
        when(error = library("ProtonApiException", "exists", Some(2500))) as the_server_reports_exists to match_pattern!(Error::NameExists)
        when(error = library("ProtonApiException", "bad", Some(2001))) as the_server_rejects_the_name to match_pattern!(Error::InvalidName(_))
        when(error = library("ProtonApiException", "other", Some(5000))) as it_is_unrelated to match_pattern!(Error::Library { .. })
    }

    expect(upload_revision_error(error)) as a_revision_upload_error {
        when(error = library("ProtonApiException<DetailedApiResponse>", "stale", Some(2500))) as already_exists to match_pattern!(Error::RevisionConflict)
        when(error = library("ProtonApiException", "trashed", Some(2501))) as the_file_disappeared to match_pattern!(Error::NodeMissing)
        when(error = library("NodeNotFoundException", "missing", Some(2501))) as the_node_is_missing to match_pattern!(Error::NodeMissing)
        when(error = library("ProtonApiException", "requirements", Some(2000))) as invalid_requirements to match_pattern!(Error::Library { .. })
        when(error = library("ProtonApiException", "incompatible", Some(2511))) as incompatible_state to match_pattern!(Error::Library { .. })
        when(error = library("ProtonApiException", "quota", Some(200_001))) as quota_is_exceeded to match_pattern!(Error::Library { .. })
    }

    expect(create_request_uid(uid)) as client_create_uid {
        when(uid = Some("client-123")) as a_persisted_uid to equal(Some("client-123".to_owned()))
        when(uid = None) as no_uid to equal(None)
    }

    expect(create_folder_error(error)) as a_folder_creation_error {
        when(error = library("ProtonApiException", "exists", Some(2500))) as the_name_is_taken to match_pattern!(Error::NameExists)
        when(error = library("InvalidOperationException", PARENT_NOT_FOUND_MESSAGE, None)) as the_parent_node_is_missing to match_pattern!(Error::ParentMissing)
        when(error = library("NodeNotFoundException", "missing", Some(2501))) as the_parent_key_is_missing to match_pattern!(Error::ParentMissing)
        when(error = library("ProtonApiException", "missing", Some(2501))) as the_server_cannot_find_parent to match_pattern!(Error::ParentMissing)
        when(error = library("ProtonApiException", "invalid", Some(2001))) as the_name_is_invalid to match_pattern!(Error::InvalidName(_))
    }

    expect(move_error(error)) as a_move_error {
        when(error = library("NodeNotFoundException", "missing", Some(2501))) as the_node_disappeared to match_pattern!(Error::ParentMissing)
        when(error = library("ProtonApiException", "exists", Some(2500))) as the_target_exists to match_pattern!(Error::NameExists)
        when(error = library("ProtonApiException", "invalid", Some(2001))) as the_target_name_is_invalid to match_pattern!(Error::InvalidName(_))
    }

    expect(trash_error(error)) as a_trash_error {
        when(error = library("ProtonApiException", "missing", Some(2501))) as the_node_is_missing to match_pattern!(Error::ParentMissing)
        when(error = library("ProtonApiException", "other", Some(5000))) as it_is_unrelated to match_pattern!(Error::Library { .. })
    }

    expect(available_name_error(error)) as an_available_name_error {
        when(error = library("NodeNotFoundException", "missing", Some(2501))) as the_parent_is_missing to match_pattern!(Error::ParentMissing)
        when(error = library("ProtonApiException", "missing", Some(2501))) as the_server_cannot_find_parent to match_pattern!(Error::ParentMissing)
    }

    expect(check_node_results(results)) as batch_node_results {
        when(results = vec![pair(None)]) as the_item_succeeded to be_ok
        when(results = Vec::new()) as nothing_was_yielded to match_pattern!(Err(Error::UnexpectedReply))
        when an_item_failed_with_a_name_collision {
            let results = vec![pair(Some(sdk_error(ErrorDomain::BusinessLogic, "NodeWithSameNameExistsException", "exists", Some(2500), None)))];
            to match_pattern!(Err(Error::NameExists))
        }
    }

    expect(missing_sdk_markers()) as sdk_error_markers_missing_from_source {
        to equal(Vec::<&str>::new())
    }

    expect(media_type(name)) as the_guessed_media_type {
        when(name = "notes.txt") as a_text_file to equal("text/plain")
        when(name = "PHOTO.JPG") as an_uppercase_extension to equal("image/jpeg")
        when(name = "archive.tar.gz") as a_multi_dot_name to equal("application/gzip")
        when(name = "report.pdf") as a_pdf to equal("application/pdf")
        when(name = "README") as no_extension to equal("application/octet-stream")
        when(name = ".gitignore") as a_dotfile to equal("application/octet-stream")
        when(name = "data.unknownext") as an_unknown_extension to equal("application/octet-stream")
    }

    expect(format_modification_time(UNIX_EPOCH + Duration::new(1_700_000_000, 123_456_789))) as a_formatted_modification_time {
        to equal("2023-11-14T22:13:20.123456Z".to_owned())
    }

    expect(upload_file_fields()) as an_upload_file_request {
        to encode_every_field {
            equal(UploadFileFields {
                client_handle: Some(7),
                parent: Some("vol~parent".to_owned()),
                name: Some("notes.txt".to_owned()),
                media_type: Some("text/plain".to_owned()),
                size: Some(42),
                modified: Some("2023-11-14T22:13:20.123456Z".to_owned()),
                override_draft: Some(false),
                token: Some(9),
            })
        }
    }

    expect(upload_revision_fields()) as an_upload_revision_request {
        to encode_every_field {
            equal(UploadRevisionFields {
                client_handle: Some(7),
                revision: Some("vol~file~rev".to_owned()),
                size: Some(99),
                modified: None,
                token: Some(11),
            })
        }
    }

    expect(upload_from_file_fields()) as an_upload_from_file_request {
        to encode_every_field {
            equal((Some(13), Some("/tmp/a.data".to_owned()), true, Some(17)))
        }
    }

    expect(create_folder_fields()) as a_create_folder_request {
        to encode_every_field {
            equal((Some(3), Some("vol~parent".to_owned()), Some("docs".to_owned()), Some(5)))
        }
    }

    expect(move_node_fields()) as a_move_node_request {
        to encode_every_field {
            equal(MoveNodeFields {
                client_handle: Some(3),
                target_parent: Some("vol~new".to_owned()),
                count: 1,
                node: Some("vol~n".to_owned()),
                current_parent: Some("vol~old".to_owned()),
                current_name: Some("before".to_owned()),
                target_name: Some("after".to_owned()),
            })
        }
    }

    expect(trash_fields()) as a_trash_request {
        to encode_every_field {
            equal((Some(3), vec!["vol~n".to_owned()], true, Some(5)))
        }
    }

    expect(available_name_fields()) as an_available_name_request {
        to encode_every_field {
            equal(AvailableNameFields {
                client_handle: Some(3),
                parent: Some("vol~parent".to_owned()),
                name: Some("file (conflict).txt".to_owned()),
                target: Some(AvailableNameTarget::File.into()),
                token: Some(5),
            })
        }
    }
}
