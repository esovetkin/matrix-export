;;; matrix-export-test.el --- Matrix search tests -*- lexical-binding: t; -*-

(require 'cl-lib)
(require 'ert)
(require 'matrix-export)

(defun matrix-export-test--wait-for-request ()
  (let ((deadline (+ (float-time) 5)))
    (while (and matrix-export--process (< (float-time) deadline))
      (accept-process-output nil 0.1)))
  (should-not matrix-export--process))

(ert-deftest matrix-export-read-mark-can-be-retried-after-save-failure ()
  (let* ((directory (make-temp-file "matrix-read-state-" t))
         (parent (expand-file-name "blocked" directory))
         (matrix-export-read-state-file (expand-file-name "read.jsonl" parent))
         (matrix-export--read-state nil)
         (id (cons "!room:example.test" "$message"))
         (entry ["2026-11-24 12:00" "Alice" "Example" "Message"]))
    (unwind-protect
        (with-temp-buffer
          (write-region "block directory creation" nil parent nil 'silent)
          (matrix-export-search-mode)
          (matrix-export--load-read-state)
          (matrix-export--reset-unread-replies)
          (matrix-export--print-row id entry)
          (goto-char (point-min))
          (call-interactively (key-binding (kbd "r")))
          (should (matrix-export--message-unread-p id entry))
          (should (eq (get-text-property (point) 'face) 'matrix-export-unread))
          (should-not (file-exists-p matrix-export-read-state-file))

          (delete-file parent)
          (call-interactively (key-binding (kbd "r")))
          (should-not (matrix-export--message-unread-p id entry))
          (should-not (eq (get-text-property (point) 'face) 'matrix-export-unread))
          (call-interactively (key-binding (kbd "r")))
          (with-temp-buffer
            (insert-file-contents matrix-export-read-state-file)
            (should (equal (buffer-string) "[\"!room:example.test\",\"$message\"]\n")))
          (let ((matrix-export--read-state nil))
            (matrix-export--load-read-state)
            (should (gethash id (cdr matrix-export--read-state)))))
      (delete-directory directory t))))

(ert-deftest matrix-export-failed-search-clears-actionable-results ()
  (let* ((directory (make-temp-file "matrix-search-state-" t))
         (matrix-export-read-state-file (expand-file-name "read.jsonl" directory))
         (matrix-export-fold-state-file (expand-file-name "folds.jsonl" directory))
         (matrix-export--read-state nil)
         (matrix-export--fold-state nil)
         (matrix-export-search-history nil)
         (row '((room_id . "!room:example.test") (event_id . "$message")
                (from . "Alice") (room . "Example") (thread . "Message"))))
    (unwind-protect
        (with-temp-buffer
          (matrix-export-search-mode)
          (setq matrix-export--command
                (list "/bin/sh" "-c"
                      "case \"$4\" in
                         --query=date:bad-date) exit 1 ;;
                         --query=partial) printf '%s\\n' \"$1\"; exit 1 ;;
                         *) printf '%s\\n' \"$1\" ;;
                       esac"
                      "matrix-export-test" (json-serialize (vector row))))
          (cl-labels ((search-for (query)
                        (cl-letf (((symbol-function 'read-string) (lambda (&rest _) query)))
                          (call-interactively (key-binding (kbd "s"))))
                        (matrix-export-test--wait-for-request)
                        (goto-char (point-min)))
                      (check-cleared ()
                        (should (equal matrix-export--status " Request failed"))
                        (should-not tabulated-list-entries)
                        (should-not (tabulated-list-get-id))
                        (call-interactively (key-binding (kbd "r")))
                        (should-not (file-exists-p matrix-export-read-state-file))))
            (dolist (query '("date:bad-date" "partial"))
              (search-for "")
              (should (equal (tabulated-list-get-id) '("!room:example.test" . "$message")))
              (search-for query)
              (check-cleared))
            (search-for "")
            (should (tabulated-list-get-id))
            (cl-letf (((symbol-function 'make-process)
                       (lambda (&rest _) (error "Could not launch test command"))))
              (should-error (search-for "failed launch")))
            (check-cleared)))
      (delete-directory directory t))))

(ert-deftest matrix-export-pending-search-clears-actionable-results ()
  (let* ((directory (make-temp-file "matrix-search-state-" t))
         (matrix-export-read-state-file (expand-file-name "read.jsonl" directory))
         (matrix-export-fold-state-file (expand-file-name "folds.jsonl" directory))
         (matrix-export--read-state nil)
         (matrix-export--fold-state nil)
         (matrix-export-search-history nil)
         (room "!room:example.test"))
    (unwind-protect
        (with-temp-buffer
          (matrix-export-search-mode)
          (setq matrix-export--command
                (list "/bin/sh" "-c"
                      "case \"$5\" in
                         --query=replacement)
                           IFS= read -r ready || exit 1
                           printf '%s\\n' \"$2\" ;;
                         *) printf '%s\\n' \"$1\" ;;
                       esac"
                      "matrix-export-test"
                      (json-serialize (vector `((room_id . ,room) (event_id . "$old")
                                                (from . "Alice") (room . "Example") (thread . "Old"))))
                      (json-serialize (vector `((room_id . ,room) (event_id . "$new")
                                                (from . "Bob") (room . "Example") (thread . "New"))))))
          (matrix-export-refresh)
          (matrix-export-test--wait-for-request)
          (goto-char (point-min))
          (should (equal (tabulated-list-get-id) (cons room "$old")))

          (cl-letf (((symbol-function 'read-string) (lambda (&rest _) "replacement")))
            (call-interactively (key-binding (kbd "s"))))
          (should (process-live-p matrix-export--process))
          (should (equal matrix-export--status " Searching…"))
          (call-interactively (key-binding (kbd "r")))
          (should-not (file-exists-p matrix-export-read-state-file))
          (should-not tabulated-list-entries)
          (should-not (tabulated-list-get-id))
          (should-error (call-interactively (key-binding (kbd "RET"))) :type 'user-error)

          (process-send-string matrix-export--process "ready\n")
          (matrix-export-test--wait-for-request)
          (goto-char (point-min))
          (should (equal (tabulated-list-get-id) (cons room "$new")))
          (call-interactively (key-binding (kbd "r")))
          (with-temp-buffer
            (insert-file-contents matrix-export-read-state-file)
            (should (equal (buffer-string) "[\"!room:example.test\",\"$new\"]\n"))))
      (delete-directory directory t))))
