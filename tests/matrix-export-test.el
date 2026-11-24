;;; matrix-export-test.el --- Matrix search tests -*- lexical-binding: t; -*-

(require 'ert)
(require 'matrix-export)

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
