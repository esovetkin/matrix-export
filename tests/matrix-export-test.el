;;; matrix-export-test.el --- Matrix search tests -*- lexical-binding: t; -*-

(require 'cl-lib)
(require 'ert)
(require 'matrix-export)

(ert-deftest matrix-export-streamed-reply-replaces-room-context ()
  (let* ((directory (make-temp-file "matrix-context-" t))
         (matrix-export-read-state-file (expand-file-name "read.jsonl" directory))
         (matrix-export-fold-state-file (expand-file-name "folds.jsonl" directory))
         (matrix-export--read-state nil)
         (matrix-export--fold-state nil)
         (root '("!room:example.test" . "$root"))
         (reply '("!room:example.test" . "$reply"))
         (reply-row '((room_id . "!room:example.test") (event_id . "$reply")
                      (from . "Alice") (room . "Room") (thread . "Reply")))
         (root-row '((room_id . "!room:example.test") (event_id . "$root")
                     (from . "Alice") (room . "Room") (thread . "Root")
                     (thread_info . ((root . "$root") (position . 1) (total . 2))))))
    (unwind-protect
        (dolist (folded '(nil t))
          (with-temp-buffer
            (matrix-export-search-mode)
            (setq tabulated-list-entries (list (matrix-export--tabulated-row root-row)))
            (tabulated-list-print)
            (when folded (puthash root t matrix-export--folded-threads))
            (matrix-export--insert-room-context root nil reply-row)
            (goto-char (point-min))
            (should (equal (tabulated-list-get-id) reply))
            (should (matrix-export--context-group (tabulated-list-get-entry)))
            (let ((regular (list
                            (matrix-export--tabulated-row
                             (append reply-row '((reply . t) (thread_info . ((root . "$root")
                                                                            (position . 2)
                                                                            (total . 2)))))))))
              (matrix-export--index-unread-replies regular)
              (matrix-export--append-search-rows regular)
              (setcdr tabulated-list-entries regular))
            (should-not matrix-export--context-entries)
            (should (equal (tabulated-list-get-id) (if folded root reply)))
            (unless folded
              (should (equal (matrix-export--thread-key (tabulated-list-get-entry)) root))
              (call-interactively (key-binding (kbd "TAB"))))
            (goto-char (point-min))
            (should (equal (tabulated-list-get-id) root))
            (forward-line 1)
            (should (eobp))
            (goto-char (point-min))
            (call-interactively (key-binding (kbd "TAB")))
            (forward-line 1)
            (should (equal (tabulated-list-get-id) reply))
            (forward-line 1)
            (should (eobp))))
      (delete-directory directory t))))

(ert-deftest matrix-export-n-expands-room-context-without-splitting-thread ()
  (let* ((directory (make-temp-file "matrix-context-" t))
         (matrix-export-read-state-file (expand-file-name "read.jsonl" directory))
         (matrix-export-fold-state-file (expand-file-name "folds.jsonl" directory))
         (matrix-export--read-state nil)
         (matrix-export--fold-state nil)
         (room "!room:example.test")
         (root (cons room "$root")))
    (unwind-protect
        (with-temp-buffer
          (matrix-export-search-mode)
          (setq matrix-export--command '("matrix-export-test"))
          (cl-labels ((row (id &optional position)
                        (append `((room_id . ,room) (event_id . ,id)
                                  (from . "Alice") (room . "Room") (thread . ,id))
                                (when position
                                  `((thread_info . ((root . "$root") (position . ,position)
                                                    (total . 2)))))))
                      (visible ()
                        (save-excursion
                          (goto-char (point-min))
                          (let (ids)
                            (while (not (eobp))
                              (push (cdr (tabulated-list-get-id)) ids)
                              (forward-line 1))
                            (nreverse ids)))))
            (setq tabulated-list-entries
                  (list (matrix-export--tabulated-row (row "$root" 1))))
            (tabulated-list-print)
            (goto-char (point-min))
            (let ((responses (list
                              (list "$root" "$root" (row "$older1") (row "$newer1"))
                              (list "$older1" "$newer1" (row "$older2") (row "$reply"))
                              (list "$older2" "$reply" :null (row "$newer2")))))
              (cl-letf (((symbol-function 'process-file)
                         (lambda (_program _infile _destination _display &rest args)
                           (pcase-let ((`(,older-from ,newer-from ,older ,newer) (pop responses)))
                             (should (equal args (list "context" (concat "--room=" room)
                                                       "--event=$root"
                                                       (concat "--older-from=" older-from)
                                                       (concat "--newer-from=" newer-from))))
                             (insert (json-serialize `((older . ,older) (newer . ,newer))))
                             0))))
                (call-interactively (key-binding (kbd "n")))
                (should (equal (tabulated-list-get-id) root))
                (let ((more (mapcar #'matrix-export--tabulated-row
                                    (list (row "$reply" 2) (row "$other")))))
                  (matrix-export--append-search-rows more)
                  (setcdr tabulated-list-entries more))
                (call-interactively (key-binding (kbd "TAB")))
                (dotimes (_ 2)
                  (call-interactively (key-binding (kbd "n")))
                  (should (equal (tabulated-list-get-id) root)))
                (should (equal (visible)
                               '("$newer2" "$newer1" "$root" "$older1" "$older2" "$other")))
                (should-not (assoc (cons room "$reply") matrix-export--context-entries))
                (call-interactively (key-binding (kbd "TAB"))))
              (should-not responses))
            (should (equal (visible)
                           '("$newer2" "$newer1" "$root" "$reply" "$older1" "$older2" "$other")))
            (call-interactively (key-binding (kbd "TAB")))
            (should (equal (visible)
                           '("$newer2" "$newer1" "$root" "$older1" "$older2" "$other")))
            (call-interactively (key-binding (kbd "TAB")))
            (should (equal (visible)
                           '("$newer2" "$newer1" "$root" "$reply" "$older1" "$older2" "$other")))
            (matrix-export--clear-results)
            (should-not matrix-export--context-bounds)
            (should-not matrix-export--context-entries)))
      (delete-directory directory t))))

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

(ert-deftest matrix-export-view-attachment-launches-chosen-viewer ()
  (let* ((directory (make-temp-file "matrix-download-" t))
         (matrix-export-download-directory directory)
         (matrix-export-fold-state-file (expand-file-name "folds.jsonl" directory))
         (matrix-export-read-state-file (expand-file-name "read.jsonl" directory))
         (matrix-export--read-state nil)
         (matrix-export--fold-state nil)
         (matrix-export-viewer-history nil)
         (path (expand-file-name "a file.pdf" directory))
         (viewer (expand-file-name "test viewer" directory))
         (capture (expand-file-name "viewer-arguments" directory))
         (id '("!room:example.test" . "$file"))
         (process-environment (copy-sequence process-environment)))
    (unwind-protect
        (progn
          (write-region "downloaded" nil path nil 'silent)
          (write-region
           "#!/bin/sh\nprintf '%s\\n' \"$@\" > \"$MATRIX_TEST_CAPTURE.tmp\"\nmv \"$MATRIX_TEST_CAPTURE.tmp\" \"$MATRIX_TEST_CAPTURE\"\n"
           nil viewer nil 'silent)
          (set-file-modes viewer #o700)
          (setenv "MATRIX_TEST_CAPTURE" capture)
          (dolist (mode '(matrix-export-search-mode matrix-export-message-mode))
            (with-temp-buffer
              (funcall mode)
              (if (eq mode 'matrix-export-message-mode)
                  (setq matrix-export--preview-id id)
                (matrix-export--print-row id ["" "Alice" "Room" "Attachment"])
                (goto-char (point-min)))
              (setq matrix-export--command
                    (list "/bin/sh" "-c"
                          "test \"$2\" = attachment &&
                           test \"$3\" = '--room=!room:example.test' &&
                           test \"$4\" = '--event=$file' &&
                           test \"$5\" = --directory &&
                           test \"$6\" = \"$(dirname \"$MATRIX_TEST_CAPTURE\")\" &&
                           printf '%s\\n' \"$1\""
                          "matrix-export-test" (json-serialize path)))
              (let ((lookup (symbol-function 'executable-find)))
                (cl-letf (((symbol-function 'executable-find)
                           (lambda (name &rest args)
                             (if (equal name "xdg-open") viewer (apply lookup name args))))
                          ((symbol-function 'read-shell-command)
                           (lambda (&rest _)
                             (if (eq mode 'matrix-export-message-mode) ""
                               (concat (shell-quote-argument viewer) " --example")))))
                  (call-interactively (key-binding (kbd "v")))))
              (let ((deadline (+ (float-time) 5)))
                (while (and (not (file-exists-p capture)) (< (float-time) deadline))
                  (accept-process-output nil 0.1)))
              (with-temp-buffer
                (insert-file-contents capture)
                (should (equal (buffer-string)
                               (concat (when (eq mode 'matrix-export-search-mode) "--example\n")
                                       path "\n"))))
              (delete-file capture))))
      (delete-directory directory t))))
